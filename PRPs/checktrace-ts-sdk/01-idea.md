---
created: 2026-02-26
updated: 2026-02-26
revision: 1.0.0
based_on: []
status: draft
---
# Idea: checktrace TypeScript SDK (@checktrace/js)

**Type:** new_feature

## Description

Create a TypeScript SDK for checktrace distributed tracing. Currently checktrace exists only as a Python SDK (`/mnt/d/Vibe_coding_projects/checktrace/src/checktrace/`). With Vibrary and other services moving to TypeScript, a TS client is needed to send checkpoints/traces to TraceHub's HTTP API.

The TS SDK should mirror the Python SDK's API surface: create traces, add checkpoints, set status, attach metadata — all via HTTP calls to the TraceHub server.

## User Value

As a TypeScript service developer, I want to instrument my Hono/Express/Node services with checktrace so that I get distributed tracing across the entire platform (both Python and TS services) in a single TraceHub dashboard.

## Research Summary

### Existing Python SDK API Surface
```python
# Core usage pattern
from checktrace import CheckTrace
ct = CheckTrace(project="vibrary", source_id="VB", tracehub_url="...", secret="...")
trace = ct.create_trace(correlation_id="abc", metadata={...})
trace.checkpoint("stage_1_start", status="running")
trace.checkpoint("stage_1_done", status="completed", metadata={...})
trace.set_status("completed")
```

### TraceHub HTTP API
The Python SDK sends HTTP POST requests to TraceHub. The TS SDK just needs to replicate these HTTP calls with proper auth (secret header).

### Recommended Approach
- Single package: `@checktrace/js`
- Zero dependencies (use built-in `fetch`)
- Mirror Python API: `CheckTrace` class → `createTrace()` → `checkpoint()` / `setStatus()`
- Zod for optional runtime validation
- ESM + CJS dual export

### Libraries/Tools
- None required — pure `fetch` calls
- Optional: `zod` for payload validation

### Known Gotchas
- TraceHub API contract must match Python SDK expectations
- Secret auth header format must match

## Existing Codebase
**Python SDK:** `/mnt/d/Vibe_coding_projects/checktrace/src/checktrace/`
**TraceHub server:** Receives traces via HTTP

## Initial Scope Estimate
**Complexity:** low
**Affected areas:** New package only, no existing code changes
**Estimated LOC:** ~300-500

## Consumers
- Vibrary TS server (NFR-06 in vibrary-ts-port PRD)
- Future TS services on the platform

## Next Step
Run: `/s2-prd /mnt/d/Vibe_coding_projects/checktrace/PRPs/checktrace-ts-sdk/01-idea.md`
