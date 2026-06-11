# Multi-core (multiple xray instances)

This document describes the multi-core feature: running **several xray
processes** behind one Marzban panel, each serving a disjoint slice of the
inbound set on its own gRPC API port.

> **Status: WIP, not runtime-tested.** The local/master-core path is wired
> end-to-end in the panel. The remote-node path needs a node-agent that can run
> multiple xray processes (see "Remote nodes" below). **Do not deploy to
> production without validating on a test node first.**

## Why

A single xray process mixing very different inbounds (e.g. `xhttp+reality` on
:443, `vless+reality` on :8443, a `shadowsocks-2022` reserve) couples their
fate: one bad config push or an OOM takes everything down, and a connection
storm on one transport (e.g. XHTTP `packet-up`) starves the rest. Splitting
inbounds across independent processes isolates blast radius and lets each
transport be restarted/tuned on its own.

## Architecture

```
                 XRayConfig (master)            node_xray_instances (DB)
                       │                                  │
                       ▼                                  ▼
              XRayConfigManager  ──assign(name, tags, port)──┐
                       │  slice_for(name) → XRayConfig slice  │
                       ▼                                      ▼
   XRayCore ── start_instance(name, slice) ──►  XRayProcess(name)  (one per instance)
   (manager)                                     ├─ own subprocess + api_port
                                                 ├─ own log buffer
                                                 └─ own restart lock
```

### Pieces

| Layer | File | Role |
|-------|------|------|
| Data | `app/db/models.py` `NodeXRayInstance` | one row per instance: `node_id` (NULL = local core), `name`, `api_port`, `inbound_tags`, `status` |
| Data | `nodes.node_type` column | explicit `rest`/`rpyc` transport (replaces the runtime socket probe) |
| Config | `XRayConfig.slice_inbounds(tags, api_port)` | a config keeping only the given inbounds, with a fresh API inbound on `api_port` |
| Config | `XRayConfigManager` | owns master config + `name → tags/port` map; `slice_for()`, thread-safe `snapshot()` |
| Process | `XRayProcess` | exactly one xray subprocess (lifecycle + logs + restart lock) |
| Process | `XRayCore` | manages `name → XRayProcess`; `*_instance()` methods; back-compat facade over `DEFAULT_INSTANCE` |
| Orchestration | `operations.start_local_core()` | starts the default instance, or all defined local instances |
| API | `/api/node/{id}/instances` | sudo CRUD over instance definitions |

### Backward compatibility

With **no** `node_xray_instances` rows, everything behaves exactly as before:
there is one implicit `default` instance owning every inbound, and
`xray.core.start/stop/restart/started/get_logs` operate on it. `start_local_core`
falls straight through to `xray.core.start(config)`.

## Using it (local core)

1. Define an instance that owns a subset of inbound tags on its own API port:

   ```http
   POST /api/node/0/instances        # node 0 placeholder; local-core CRUD wiring TBD
   { "name": "reality-443", "api_port": 62052, "inbound_tags": ["VLESS-XHTTP-REALITY"] }
   ```

   The implicit `default` instance keeps every inbound **not** claimed here.

2. Restart the panel (or trigger a core restart). `start_local_core` registers
   each instance in `XRayConfigManager` and starts one `XRayProcess` per
   instance with its config slice.

> The REST CRUD currently targets `node_id` (remote nodes). Local-core instance
> management (`node_id = NULL`) is stored and orchestrated, but a dedicated
> `/api/core/instances` surface is still TODO.

## Remote nodes (needs node-agent work)

Each remote node runs the `marzban-node` agent, which today manages **one** xray
process (`/start`, `/restart`, single gRPC API). Running multiple instances on a
remote node therefore requires the **agent** to support multiple processes too —
that lives in a separate repository and is **not** part of this change. The
panel-side data model and management API are ready for it; until the agent
supports it, each remote node is effectively one instance.

## What still needs validation / work

- [ ] End-to-end runtime test of local multi-instance on a throwaway node
- [ ] `/api/core/instances` endpoints for local-core (`node_id = NULL`)
- [ ] Health-check + `record_usages` fan-out across local instance API ports
      (currently aggregate over `xray.api` + node APIs only)
- [ ] User add/remove fan-out to every local instance that owns the inbound
- [ ] Remote-node agent support for multiple processes
- [ ] Routing/outbound correctness of sliced configs (balancers, `fallbacks`)
