# Artifacts

Some external files are required for migrations to take place.

* [VMware sources](sources/vmware.md#disk-library) default to OpenVDDK, built into `x86_64` worker images. Migrations queued with `vmware` require the VMware VIX disklib (VDDK) tarball, including migrations already queued at upgrade.
  The tarball must contain a single VDDK installation with `lib64/libvixDiskLib.so.8`, `.7` or `.6`. The top folder can have any name.

* Windows VMs require the [virtio-win drivers](https://github.com/virtio-win/virtio-win-pkg-scripts/blob/master/README.md) to be imported into Migration Manager

`````{tabs}

````{group-tab} Web interface

Use `Setup` to upload the Windows VirtIO drivers for `x86_64`, the VMware VIX SDK, or both.

![Artifact setup](../images/artifacts-setup.png)

Use `Create artifact` for customized artifacts for particular operating systems, versions, or architectures:

![Custom artifacts](../images/artifacts-custom.png)

````

````{group-tab} Command line

Adding the VMware SDK (for migrations queued with `vmware`)

    migration-manager artifact upload sdk vmware /path/to/VMware-vix-disklib.tar.gz

Adding the VirtIO Windows drivers ISO

    migration-manager artifact upload driver windows /path/to/virtio-win.iso x86_64

````

`````

```{note}
Architectures for different Windows VMs being migrated require their own artifacts.
```
