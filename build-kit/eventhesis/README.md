# Eventhesis get_slice fixtures

These two files are real `get_slice` JSON payloads for a synthetic example model. They are unchanged from the Eventhesis server. They contain no account or workspace ids.

| File | Slice |
|---|---|
| `get_slice-place-order.payload.json` | state-change slice "Place Order" |
| `get_slice-order-ticket.payload.json` | state-view slice "Order Ticket" |

These fields can change between Eventhesis versions. Do not assert on their exact values:

- `currentSeq`
- the wording of `buildGuidance` and `buildChecklist`
- `status`
- what `context` includes
- any instruction text

The `figmaUrl` values are placeholder links from the example model.

The field mapping onto the LawnDart slice spec is in [docs/EVENTHESIS.md](../../docs/EVENTHESIS.md). The slice spec itself does not depend on these files.
