from elasticsearch import Elasticsearch

# Initialize the client (ignoring SSL warnings for local self-signed certs)
es = Elasticsearch(
    "https://localhost:9200",
    basic_auth=("elastic", "L5hFi8L_rq*xO0qVgJ9f"),
    verify_certs=False  # Only use False for local development!
)

# Index a document
resp = es.index(index="my-index", id="1", document={"title": "Hello Elastic"})
print(resp['result'])