#!/bin/sh

# This is a very naive approach at creating network interface aliases for a newly migrated VM.
# It assumes the order of NICs in the source VM will match the order of the migrated VM.
# The script will look at possible configurations in the following order:
#  1. netplan (Ubuntu, possibly some Debian)
#  2. /etc/netplan/00-installer-config.yaml file (Ubuntu <= 18.04)
#  3. /etc/NetworkManager/system-connections/*.nmconnection (newer NetworkManager RHEL config)
#  4. /etc/network/interfaces (classic Debian network config)
#  5. /etc/systemd/network/10-cloud-init-*.network (Amazon Linux)
#  6. /etc/sysconfig/network{,-scripts}/ifcfg-* (older RHEL/SUSE network config)

if [ $# -ne 1 ]; then
  exit 0
fi

hwaddrs="${1}"

process_devs () {
    echo "Applying network udev rules"
    set -ex
    conf_file="/etc/udev/rules.d/00-net-symlink.rules"
    rules=
    _device_num=1
    for mac in ${hwaddrs} ; do
        name="$(printf '%s\n' "${1}" | sed -n "${_device_num}p")"
        if [ -z "${name}" ]; then
          break
        fi

        mac="$(printf '%s\n' "${mac}" | tr 'ABCDEF' 'abcdef')"
        line="SUBSYSTEM==\"net\", ACTION==\"add\", ATTR{address}==\"${mac}\", NAME=\"${name}\""
        echo "Applying: ${line}"
        rules="${rules}${line}
"
        _device_num=$((_device_num + 1))
    done

    [ -n "${rules}" ] || return 0

    # Write only into a regular file, with no symbolic link on the path: the chroot shares /dev and /proc with the
    # worker, so a link could point out of the guest.
    for path in /etc /etc/udev /etc/udev/rules.d "${conf_file}"; do
        if [ -L "${path}" ]; then
            echo "${path} is a symbolic link" >&2
            return 1
        fi
    done

    if [ -e "${conf_file}" ] && [ ! -f "${conf_file}" ]; then
        echo "${conf_file} is not a regular file" >&2
        return 1
    fi

    tmp="$(mktemp "${conf_file}.mm-new.XXXXXX")"
    trap 'rm -f "${tmp}"' 0
    src=/dev/null
    if [ -e "${conf_file}" ]; then
        src="${conf_file}"
    fi

    # Replace each earlier generated rule of a paired MAC in its place, so its order against other rules stays.
    # The rules of the other paired MACs go at the end. A line that continues the line before is never replaced.
    # The awk program writes the file itself and prints the number of bytes that it wrote: some awk versions do not
    # report a failed write (a full disk), so the script compares that number with the size of the file.
    expected="$(MM_RULES="${rules}" LC_ALL=C awk -F '"' -v out="${tmp}" '
        function emit(s) {
            print s > out
            n += length(s) + 1
        }
        BEGIN {
            n = split(ENVIRON["MM_RULES"], lines, "\n")
            for (i = 1; i <= n; i++) {
                if (lines[i] == "")
                    continue
                split(lines[i], f, "\"")
                rule[f[6]] = lines[i]
                order[++m] = f[6]
            }
            n = 0
        }
        !cont && /^SUBSYSTEM=="net", ACTION=="add", ATTR[{]address[}]=="[^"]+", NAME="[^"]+"$/ && (tolower($6) in rule) {
            mac = tolower($6)
            if (!(mac in done))
                emit(rule[mac])
            done[mac] = 1
            next
        }
        # Like udev, a comment line neither ends nor starts a continued rule.
        /^[ \t]*#/ {
            emit($0)
            next
        }
        {
            emit($0)
            cont = /\\\r?$/
        }
        END {
            for (i = 1; i <= m; i++) {
                if (!(order[i] in done))
                    emit(rule[order[i]])
                done[order[i]] = 1
            }
            close(out)
            print n + 0
        }
    ' "${src}")"
    if [ "${expected}" != "$(wc -c < "${tmp}" | tr -d ' ')" ]; then
        echo "Failed to write ${tmp}" >&2
        return 1
    fi

    # Keep the existing inode, including its ACL and SELinux label.
    cat "${tmp}" > "${conf_file}"
}

NETPLAN_DEVS=$(netplan get ethernets | grep -v "^  " | sed -e "s/://")
NETPLAN_CFG_DEVS=$(grep -v "^\s*#" /etc/netplan/00-installer-config.yaml \
  | awk '/^  ethernets:/ {next} /^    e.*:/ {print} /^  [^ ]/ {exit}' \
  | sed -e "s/^\s*//g" -e "s/://" | sort | uniq)
NETWORKMANAGER_DEVS=$(grep -P -h -o "(?<=interface-name\=).*" /etc/NetworkManager/system-connections/*.nmconnection | sort | uniq | grep -v "^lo$")
NET_INTERFACES_DEVS=$(grep -P -o "(?<=iface ).*(?= inet)" /etc/network/interfaces | sort | uniq | grep -v "^lo$")
NET_SYSTEMD_DEVS=$(grep "^Name=" /etc/systemd/network/10-cloud-init-*.network | cut -d'=' -f2)
# shellcheck disable=SC2046,SC3009
NET_SCRIPTS_DEVS=$(basename -a $(find /etc/sysconfig/network{,-scripts}/ifcfg-* -exec grep -L '^ONBOOT="\?no' {} +) | grep -P -o "(?<=ifcfg-).*" | sort | uniq | grep -v "lo$" | grep -v "\.bak$")

if   [ ${#NETPLAN_DEVS} -gt 0 ]; then
    echo "Processing netplan devs: [${NETPLAN_DEVS}]"
    process_devs "${NETPLAN_DEVS}"
elif [ ${#NETPLAN_CFG_DEVS} -gt 0 ]; then
    echo "Processing netplan config file devs: [${NETPLAN_CFG_DEVS}]"
    process_devs "${NETPLAN_CFG_DEVS}"
elif [ ${#NETWORKMANAGER_DEVS} -gt 0 ]; then
    echo "Processing NetworkManager devs: [${NETWORKMANAGER_DEVS}]"
    process_devs "${NETWORKMANAGER_DEVS}"
elif [ ${#NET_INTERFACES_DEVS} -gt 0 ]; then
    echo "Processing /etc/network/interfaces devs: [${NET_INTERFACES_DEVS}]"
    process_devs "${NET_INTERFACES_DEVS}"
elif [ ${#NET_SYSTEMD_DEVS} -gt 0 ]; then
    echo "Processing systemd-network devs: [${NET_SYSTEMD_DEVS}]"
    process_devs "${NET_SYSTEMD_DEVS}"
elif [ ${#NET_SCRIPTS_DEVS} -gt 0 ]; then
    echo "Processing sysconfig devs: [${NET_SCRIPTS_DEVS}]"
    process_devs "${NET_SCRIPTS_DEVS}"
else
  echo "Found no network devices"
fi
