# Day 8: Quick revision

Recreated study materials based on the posted lesson topics and official documentation. Not the original attachment.

- **What does a mapper emit?** Intermediate key–value pairs.
- **Which step sends records between workers?** The shuffle.
- **What does sorting/grouping accomplish?** It brings each reducer’s values together by key.
- **Can a Hadoop combiner be required for correctness?** No.
- **Why carry sum and count for an average?** It preserves weighting when partials have different sizes.
- **What creates a hot key?** Many records share a single key.
- **What determines completion under the simple skew model?** The busiest reducer.
- **Will more reducers alone fix one hot key?** Not necessarily; one key can remain assigned to one reducer.
- **Where should you check real Spark skew?** Actual task duration, input and shuffle metrics.
- **What is a safe basic local aggregate for word count?** Sum emitted counts by word.
