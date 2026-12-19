//! Derive session and project activity from ordered run, engine and store updates.
//! Publishing a change to the transport is the caller's responsibility.
use crate::app::runs::BusyUpdate;
use crate::engine::SessionActivity;
use hya_domain::domain::{ProjectId, SessionId};
use hya_session::store::{SessionPlacement, SessionPlacementChange};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionListNotice {
    Busy {
        session: SessionId,
        busy: bool,
    },
    Deleted {
        session: SessionId,
        project: Option<ProjectId>,
    },
}
#[derive(Default)]
struct Tracked {
    is_root: bool,
    project: Option<ProjectId>,
    archived: bool,
    created: bool,
    archive_seq: u64,
    run: bool,
    turn: bool,
    service: bool,
}
impl Tracked {
    fn busy(&self) -> bool {
        self.run || self.turn || self.service
    }
    fn busy_project(&self) -> Option<ProjectId> {
        self.project.filter(|_| !self.archived && self.busy())
    }
}
#[derive(Default)]
pub(super) struct BusyIndex {
    sessions: HashMap<SessionId, Tracked>,
    projects: HashMap<ProjectId, usize>,
}

#[derive(Default)]
pub(super) struct Change {
    // Publish the new set before subscribers are told to reread it.
    pub(super) projects: Option<HashSet<ProjectId>>,
    pub(super) refresh: bool,
    pub(super) session: Option<SessionListNotice>,
}

impl BusyIndex {
    pub(super) fn new(rows: HashMap<SessionId, SessionPlacement>) -> Self {
        let mut idx = BusyIndex::default();
        for (s, r) in rows {
            idx.sessions.insert(
                s,
                Tracked {
                    is_root: r.parent.is_none(),
                    project: r.project,
                    archived: r.archived,
                    created: true,
                    archive_seq: r.archive_seq.0,
                    ..Default::default()
                },
            );
        }
        idx
    }

    pub(super) fn observe(&mut self, update: BusyUpdate) -> Change {
        match update {
            BusyUpdate::Run(s, b) => self.transition(s, |e| e.run = b),
            BusyUpdate::Engine(SessionActivity::Turn(s, b)) => self.transition(s, |e| e.turn = b),
            BusyUpdate::Engine(SessionActivity::ServiceLease(s, b)) => {
                self.transition(s, |e| e.service = b)
            }
            BusyUpdate::Placement(SessionPlacementChange::Created(s, par, proj)) => self
                .transition(s, |e| {
                    (e.created, e.is_root, e.project) = (true, par.is_none(), proj);
                }),
            BusyUpdate::Placement(SessionPlacementChange::Archived(s, seq, a)) => {
                self.transition(s, |e| {
                    if seq.0 > e.archive_seq {
                        (e.archive_seq, e.archived) = (seq.0, a);
                    }
                })
            }
            BusyUpdate::Placement(SessionPlacementChange::Deleted(s)) => self.delete(s),
        }
    }

    fn delete(&mut self, s: SessionId) -> Change {
        let Some(e) = self.sessions.remove(&s) else {
            return Change::default();
        };
        let changed = e.busy_project().is_some_and(|p| self.dec_project(p));
        Change {
            projects: changed.then(|| self.projects.keys().copied().collect()),
            refresh: changed || (e.is_root && e.project.is_some()),
            session: e.is_root.then_some(SessionListNotice::Deleted {
                session: s,
                project: e.project,
            }),
        }
    }
    fn dec_project(&mut self, p: ProjectId) -> bool {
        if let Some(c) = self.projects.get_mut(&p) {
            *c -= 1;
            if *c == 0 {
                self.projects.remove(&p);
                return true;
            }
        }
        false
    }

    fn transition(&mut self, s: SessionId, f: impl FnOnce(&mut Tracked)) -> Change {
        let e = self.sessions.entry(s).or_default();
        let (was_root, old_p) = (e.is_root && e.busy(), e.busy_project());
        f(e);
        let (now_root, new_p) = (e.is_root && e.busy(), e.busy_project());
        if !e.created && !e.busy() && e.archive_seq == 0 {
            self.sessions.remove(&s);
        }
        let mut changed = false;
        if new_p != old_p {
            let rem = old_p.is_some_and(|id| self.dec_project(id));
            let add = new_p.is_some_and(|id| {
                let c = self.projects.entry(id).or_default();
                *c += 1;
                *c == 1
            });
            changed = rem || add;
        }
        Change {
            projects: changed.then(|| self.projects.keys().copied().collect()),
            refresh: changed,
            session: (was_root != now_root).then_some(SessionListNotice::Busy {
                session: s,
                busy: now_root,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use BusyUpdate::{Engine, Placement, Run};
    use SessionPlacementChange::{Archived, Created, Deleted};
    use hya_domain::domain::EventSeq;

    #[test]
    fn a_root_and_its_child_publish_only_project_membership_changes() {
        let mut index = BusyIndex::default();
        let (s, c, p) = (SessionId::new(), SessionId::new(), ProjectId::new());
        // Activity can arrive before placement has been read.
        let early = index.observe(Run(s, true));
        assert!(early.session.is_none() && !early.refresh && early.projects.is_none());
        let root = index.observe(Placement(Created(s, None, Some(p))));
        assert_eq!(root.projects, Some(HashSet::from([p])));
        assert_eq!(
            root.session,
            Some(SessionListNotice::Busy {
                session: s,
                busy: true
            })
        );
        index.observe(Placement(Created(c, Some(s), Some(p))));
        let child = index.observe(Engine(SessionActivity::Turn(c, true)));
        assert!(child.projects.is_none() && child.session.is_none() && !child.refresh);
        let deleted = index.observe(Placement(Deleted(s)));
        assert!(deleted.refresh && deleted.projects.is_none());
        assert_eq!(
            deleted.session,
            Some(SessionListNotice::Deleted {
                session: s,
                project: Some(p)
            })
        );
        let finished = index.observe(Engine(SessionActivity::Turn(c, false)));
        assert!(finished.refresh && finished.session.is_none());
        assert_eq!(finished.projects, Some(HashSet::new()));
    }

    #[test]
    fn bootstrapped_archive_order_survives_stale_notifications_and_service_leases() {
        let (s, p) = (SessionId::new(), ProjectId::new());
        let row = SessionPlacement {
            parent: None,
            project: Some(p),
            workdir: "/w".into(),
            archived: true,
            archive_seq: EventSeq(4),
        };
        let mut index = BusyIndex::new(HashMap::from([(s, row)]));
        let lease = index.observe(Engine(SessionActivity::ServiceLease(s, true)));
        assert!(lease.projects.is_none() && !lease.refresh);
        assert_eq!(
            lease.session,
            Some(SessionListNotice::Busy {
                session: s,
                busy: true
            })
        );
        for seq in [3, 4] {
            let old = index.observe(Placement(Archived(s, EventSeq(seq), false)));
            assert!(old.projects.is_none() && !old.refresh && old.session.is_none());
        }
        let active = index.observe(Placement(Archived(s, EventSeq(5), false)));
        assert_eq!(active.projects, Some(HashSet::from([p])));
        assert!(active.refresh && active.session.is_none());
        index.observe(Run(s, true));
        let done = index.observe(Engine(SessionActivity::ServiceLease(s, false)));
        assert!(done.projects.is_none() && done.session.is_none() && !done.refresh);
        let deleted = index.observe(Placement(Deleted(s)));
        assert_eq!(deleted.projects, Some(HashSet::new()));
        assert!(deleted.refresh);
        let duplicate = index.observe(Placement(Deleted(s)));
        assert!(duplicate.projects.is_none() && duplicate.session.is_none() && !duplicate.refresh);
    }
}
