# Owner annotations on response text

The event inspector can save a private review note on one retained assistant entry of an immutable response. The authenticated event annotations resource accepts GET to list notes and POST to save one. A note carries the zero-based entry index, UTF-16 start and exclusive end offsets, and plain text. The event primary key comes from the path. Offsets preserve the identity of repeated phrases and align with browser ranges, including astral characters.

A separate table references the event with cascading deletion. One row per range makes a retried save idempotent and lets the owner revise a note at the same range. Reads join the event owner, and writes resolve the event under the authenticated principal before validating the role, content and range. The recorded conversation, searches and shared snapshot representation remain independent of private notes. Existing events require no backfill.

Notes accept up to 4096 UTF-16 code units to match the browser textarea.

Deploy the additive migration and API before enabling the corresponding web client. Validation exercises repeated sentences, surrogate boundaries, unavailable content, owner scoping, and reopening the event in the browser. The PR links the companion implementation and trial evidence.
