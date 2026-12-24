# Domain rules of Kiroku

What the service does and must keep doing. The ADRs of `kumi-blocks/architecture` say why. Update this file in the
same commit that changes the behavior.

- The hash input format (`kiroku.v1`, canonical JSON in the RFC 8785 style, RFC 3339 UTC dates with nine digits) is a stored contract. Changing it breaks verification of every existing chain.
- Kiroku is an extension the customer turns on and off, not a product (ADR 41).
- Kiroku records what the services publish. It does not decide what is audited. A missing fact is fixed in the service's outbox, not inferred here.
- The tenant of an ingested fact comes from the event envelope, not from the registry gate. Facts written before a suspension still enter the trail. Whether the trail was on is decided by `ce_time`, never by the time of reading, in `internal/audit/adapters/tenants`; Kanri facts and operator acts always enter.
- A new per-tenant loop goes in the supervisor's list, so it also runs in the hourly pass of a tenant with the trail off. Loops ask `Trail.IsOn`; `Admits` with the current time would open the loops of every tenant when the registry is stale.
- The public events are `kiroku.entry.v1`, written by the outbox in the ingestion transaction, and `kiroku.checkpoint.signed.v1` on `kiroku.checkpoint.v1`.
- The name of an actor is never part of an entry: it lives in `actor_labels` and is joined on read. The directory of the identity provider (`<product>.actor.v1`) wins over the name of an audit fact, and a request to forget wins over both, in any order of arrival, for good: the row stays without a name. Whatever leaves Kiroku with a name reads it from there, never from the fact.
- What a Kumi operator did to a customer is shown by the operator's id, never by the name: a fact with an `operator` block brings no name, whatever its producer sent. The trail of the platform gets the name of its people from the directory (ADR 27).
- Names enter with the trail on or off, and stop only when the erasure of the tenant closes its entry (ADR 44). `actor_labels` is erased with the tenant.
