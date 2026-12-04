# Rootless Podman release checks

Use the reviewed `container-userns` assignment in `tests/release-runtimes.json` for checks that require Bubblewrap inside a disposable container. Use `container-userns-or-vm` for checks that prefer Podman and can also run in a full VM. Flow's full-stack release checks use this second assignment. The release controller consumes the host operator’s profile.

```json
{
  "podman": "/usr/bin/podman",
  "podman_image": "sha256:<64 lowercase hexadecimal digits>"
}
```

Enroll an immutable local image with Python 3, Bubblewrap, Git, tar, an offline toolchain and the harness dependencies. For builds, provide Cargo and rustc on the image’s PATH and stage the registry under `/opt/ascin-toolchain/cargo/registry`. The controller copies this registry into a case-private Cargo home. The selected image must have the release staging directory `/var/lib/ascin/release-test` available. Keep host credentials, sockets and project data out of the image. An operator-supplied absolute executable can select dedicated rootless Podman storage.

Qualification requires a non-root host service account, a working local Podman engine with cgroup memory and task limits, and support for nested user namespaces. The runner verifies the image ID, mounts it read-only with Podman, and runs UID/GID 1000 in an isolated mapping. A one-ID host account can use Podman’s VFS storage. The container gets private temporary storage, no external network, zero effective capabilities, `no-new-privileges` and seccomp filtering. Its Bubblewrap worker must reject further user namespaces and hide the outer source directory. Tests receive the pinned checkout and compiled harnesses only after the container starts. The controller verifies digests before running the reviewed tests.

The procfs configuration lets Bubblewrap set a limit in its own user namespace. It masks other sysctls and presents the two overflow-ID values read-only. Podman sets `ASCIN_CARGO_PROCLESS=1` for Cargo workers in this lane. Their Bubblewrap namespace omits procfs, resolves the C linker explicitly, and launches rustc and rustdoc with the enrolled sysroot and GNU linker. The regular native and VM environments retain their procfs mount. Qualify each selected harness under the service account and record its actual result. A failed or unavailable harness leaves the release check incomplete.

When the preferred Podman runner cannot start the suite, record the preflight reason and use the enrolled VM for the same pinned harnesses. Required Podman-only checks still require Podman. A test failure or timeout during the suite, a source or artifact mismatch, or failed cleanup leaves the release check incomplete.

Run the local argument/identity checks with `python3 -B tests/release_podman.py`. The release proof records the selected harnesses, the container engine and pinned image alongside the source and binary identities.
