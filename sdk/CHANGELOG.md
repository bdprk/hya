# 1.0.0 (major)

First independent Hya SDK release. Use `hya-bus` or the existing
`hya-bundle-sdk` import with Cargo requirement `1`. Both use ABI v3.
The layout 4 source kit includes the bus directory, JSON and binary drivers.
Check optional interfaces before use; a missing directory is not a grant.

TUI extensions still declare their TUI API and minimum TUI capabilities.
The Rust client uses `hya.v2`. Neither protocol is renumbered by this release.
Old `0.1.0` archives remain identified by their original release and digest.
