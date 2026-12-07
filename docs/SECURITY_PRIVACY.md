# Trust boundaries (development)

User data stays local; the SDK accepts explicit paths only. Project object names are validated SHA-256 identifiers; ordinary traversal and symlink/junction checks precede accesses. Atomic writes use same-directory temporary files and replace; directory fsync on POSIX. Lock recovery requires explicit owner-stopped confirmation. These checks are not a hostile concurrent filesystem sandbox; the project root must be exclusively controlled by its user. Native library parsing isolation, browser security and release qualification are not yet implemented.
