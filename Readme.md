Replace <port> and <identity_file> with values received from: podman system connection list

scp -P 57135 -i /Users/admin/.local/share/containers/podman/machine/machine  ~/Downloads/go1.25.5.linux-amd64.tar.gz core@127.0.0.1:/tmp

go build -tags "exclude_graphdriver_devicemapper exclude_graphdriver_btrfs" .

subscription-manager repos --enabled=codeready-builder-for-rhel-9-x86_64-rpms
