"""Repositories: the only code that builds SQL. Each function does one statement or one short
transaction. They never commit; the caller owns the transaction.

Fencing: every worker write includes the job's `lease_token`, and returns False when zero rows
were updated, which means the worker no longer holds the lease.
"""
