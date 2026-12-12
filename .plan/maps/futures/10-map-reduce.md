---
type: grilling
blocked_by: []
undermined_by: []
assignee: Vasilii Pavlov
---

# improve load analytics

distribution map reduce:
source (get message from NATS) -> Split -> Create task in Nats queue -> workers consume task, complete, publish result (lib worker only base logic consume/run(get function as params)/publish) -> Collector wait task finish , aggregate result  and finish operation (save into db, puplish Nats , etc)
- limit for all operation (sec)
- limit for one operation (sec)

# motivating case and the reference example
- User creates search (many boards): stored in DB → CDC produces → NATS JetStream
- Distributor consumes queue, splits per-board jobs → emits to worker queues
- Worker consumes this job, processes → splits per-item jobs → emits to item worker queues → sends result to Item Collector   
- Item Collector saves results to DB/publish data next subject
