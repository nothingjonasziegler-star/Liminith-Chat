# LiminithChat

Ein serverloser P2P-Chat-Client für die Kommandozeile in Rust.

## Eigenschaften

- Kein zentraler Server
- LAN-Discovery per UDP-Multicast
- Direkte TCP-Verbindungen zwischen Peers
- Manuelle Peer-Verbindung per `--peer` möglich

## Starten

```bash
cargo run -- --name alice
```

Optional kannst du einen Peer direkt angeben:

```bash
cargo run -- --name alice --peer 192.168.1.20:9001
```

Wenn die automatische IP-Erkennung nicht passt, kannst du die veröffentlichte Adresse setzen:

```bash
cargo run -- --name alice --advertise 192.168.1.10
```

## Installieren

Install-Skripte liegen unter [scripts/](scripts/).

```bash
./scripts/install.sh
```

Direkt für die Plattform kannst du auch nutzen:

```bash
./scripts/install-linux.sh
./scripts/install-macos.sh
```

Die Skripte bauen den Release-Client und kopieren das Binary standardmäßig nach `~/.local/bin`.

Wichtige Befehle im Chat:

- `/help` zeigt die verfügbaren Befehle
- `/peers` zeigt verbundene Peers
- `/stats` zeigt Laufzeit und Zähler
- `/connect host:port` verbindet manuell zu einem Peer
- `/clear` leert den Bildschirm
- `/quit` beendet den Client

## Hinweis

Für echtes P2P ohne Server im Internet braucht man in der Praxis meist zusätzlich NAT-Traversal oder Port-Forwarding. Diese Version ist bewusst serverlos und funktioniert direkt im LAN oder mit manuell erreichbarer Peer-Adresse.
