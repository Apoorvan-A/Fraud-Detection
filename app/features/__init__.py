"""The feature store: per-user rolling behavioural features, computed on every
transaction. Two interchangeable backends (Redis vs naive Postgres) sit behind one
interface so they can be A/B benchmarked — that comparison is the headline result."""
