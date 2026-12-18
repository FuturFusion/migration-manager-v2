#!/bin/sh

set -ex

# Skip setup if systemd is not supported.
if ! which systemctl > /dev/null 2>&1 ; then
  echo "Skipping agent setup due to missing systemctl"
  exit 0
fi

# Mask the lxd-agent service.
if systemctl list-unit-files --type=service | grep -q "lxd-agent.service" ; then
  systemctl mask lxd-agent.service
fi

# If the incus agent already exists then there's nothing we need to do.
if systemctl list-unit-files --type=service | grep -q "incus-agent.service" ; then
  echo "Incus agent exists, exiting"
  exit 0
fi

# Install incus-agent into the target system.
mkdir -p /mnt/config/
(
  # release_config runs from the EXIT trap below, which shellcheck cannot follow.
  # shellcheck disable=SC2317
  release_config() {
    rc=$?
    trap - 0
    trap '' HUP INT TERM

    cd / || rc=1
    if ! umount /mnt/config/; then
      if [ "$rc" -eq 0 ]; then
        rc=1
      fi
    fi

    exit "$rc"
  }

  trap release_config 0
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM

  mount -t 9p config /mnt/config/
  cd /mnt/config/ || exit 1
  ./install.sh
)

cd /root || exit 1

# SELinux handling.
if getenforce >/dev/null 2>&1 ; then
  if ! type semanage >/dev/null 2>&1  ; then
    # If semanage is not available, manually write the labels.
    echo "/var/run/incus_agent/incus-agent    system_u:object_r:bin_t:s0" >> /etc/selinux/targeted/contexts/files/file_contexts.local
    echo "/usr/lib/systemd/incus-agent-setup    system_u:object_r:init_exec_t:s0" >> /etc/selinux/targeted/contexts/files/file_contexts.local
    sefcontext_compile -o /etc/selinux/targeted/contexts/files/file_contexts.local.bin /etc/selinux/targeted/contexts/files/file_contexts.local

    chcon system_u:object_r:file_context_t:s0 /etc/selinux/targeted/contexts/files/file_contexts.local
    chcon system_u:object_r:file_context_t:s0 /etc/selinux/targeted/contexts/files/file_contexts.local.bin
  else
    # Add labels for the binaries and scripts executed by the incus-agent service.
    semanage fcontext -N -a -t bin_t /var/run/incus_agent/incus-agent || true
    semanage fcontext -N -a -t init_exec_t /usr/lib/systemd/incus-agent-setup || true
  fi

  # Manually set the label for the file we already created because restorecon doesn't work in chroot.
  chcon system_u:object_r:init_exec_t:s0 /usr/lib/systemd/incus-agent-setup

  # SELinux labeling for existing files may not carry over so restore it for whichever files need it.
  if grep -q "^GRUB.*selinux=1" /etc/default/grub || grep -q "^SELINUX=enforcing" /etc/selinux/config ; then
    touch /.autorelabel
  fi
fi
