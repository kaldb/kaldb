<show-structure for="chapter,procedure" depth="3"/>

# Logs

How to query KalDB, the supported syntax, and using Grafana to search logs.

## Query syntax

Astra supports the Lucene query syntax, and a full reference can be found in the 
[org.apache.lucene.queryparser.classic Lucene Javadocs](https://javadoc.io/doc/org.apache.lucene/lucene-queryparser/latest/org/apache/lucene/queryparser/classic/package-summary.html).
A list of common examples can also be found below. 

### Fields

<code-block>
service:astraQuery
</code-block>

### Wildcard

<code-block>
service: astra*
</code-block>

### Range

<code-block>
http_code:[400 to 599]
</code-block>


### Boolean

#### AND

<code-block>
http_code:404 AND service:astraQuery
</code-block>

#### OR

<code-block>
service:astraQuery OR service:astraIndex
</code-block>

#### NOT
<code-block>
http_code: 404 AND NOT service:astraQuery
</code-block>

### Exists

<code-block>
_exists_:http_code
</code-block>

## Full-text search

Astra enables full-text search via the [indexerConfig.luceneConfig.enableFullTextSearch](Config-options.md#luceneconfig)
config option. Enabling this parameter will additionally index all content to an `_all` field, which then is set as the 
default query field when none are specified in the query.

<tip>Full-text search will result in more disk usage, due to the additional field indexing.</tip>

## Regex support

Astra does not currently support regex (_regexp_) style queries. 

## Grafana integration

The local Docker Compose setup provisions Grafana's built-in Elasticsearch datasource
for log queries against KalDB. No additional Grafana plugin is required.

1. Start the local environment using [Getting started](Getting-started.md).
2. Open Grafana Explore at `http://localhost:3000/explore`.
3. Select the provisioned Elasticsearch datasource for the query node.
4. Set the time range to match the ingested data and enter a Lucene query.

Datasource settings are in `config/grafana/provisioning/datasources/automatic.yml`.
For another Grafana installation, add an Elasticsearch datasource pointing at the
KalDB query endpoint on port `8081`, with the dataset name as the index and the
appropriate timestamp field for your data.
