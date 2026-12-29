# Autobus documentation

Documentation for Autobus in reading order. See [../README.md](../README.md) for the project overview, installation one-liners, and build/test commands.

1. [howto.md](howto.md): architecture walkthrough with ASCII diagrams and representative commands for 1-node, 3-node, and ~100-node topologies.
2. [guide.md](guide.md): operational user guide covering cluster sizing, systemd and Caddy/nginx setup, keys and permissions, CLI/JS/Go clients, monitoring and alerts, day-2 operations, and failure or disaster recovery.
3. [design.md](design.md): normative specification for protocol guarantees, QuePaxa registry state machine, epoch handoff and recovery, storage layout, platform IO abstraction, client wire API, CLI reference, and deterministic simulation scenarios.

Related:

- [../sim/README.md](../sim/README.md): standalone zero-dependency deterministic protocol simulator and replay instructions.
- [../README.md](../README.md): project overview, quickstart, installation, and build/test instructions.
