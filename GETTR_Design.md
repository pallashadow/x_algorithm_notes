Build a real-time in-network FLW source similar to thunder.
1. Maintain author-post-score sequences in Redis.
2. Maintain user-follow-score weight sequences in Redis.
3. Update Redis sequences in real time via a Databricks job, or refresh all sequences hourly.
4. Implement a Python microservice that, based on username, first queries user-follow, then author-post, and aggregates the results. The logic must be fully consistent with the recommendation sequence results of the existing Databricks FLW source job.


Build a real-time out-of-network TWHIN source similar to phoenix_source.
1. Maintain user-cluster-rate in Redis.
2. Maintain cluster-post data in Redis.
3. Update Redis sequences in real time via a Databricks job, or refresh all sequences hourly.
4. Implement a Python microservice whose logic must be fully consistent with the recommendation sequence results of the existing Databricks TWHIN3/4 source jobs.