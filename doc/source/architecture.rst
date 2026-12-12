Log Processing Architecture
===========================

Component Diagram
-----------------

.. uml::
    
    top to bottom direction
    
    ' For component diagram help see http://plantuml.com/component-diagram
    ' Define the components
    
    component comp1 [
    MN + CN events
    ]


    frame "Coordinating Node" as "cnserv" <<Server>> {
        frame "d1-processing" as "logagg" {
            [Log Aggregation] <<Service>>
        }
        
        database "logsolr" {
        }
        
        folder "Event Logs" as logs{
            component [JSON Log File] <<log>>
        }
        
        frame "Apache Logs" as "apache" {
            component [Apache Log File] as cn.logs <<log>>
        }
        
        [filebeat] as cn.filebeat <<Service>>

        [Log Aggregation] -down-> logs: "Events written to\nJSON log files"
        [Log Aggregation] -right-> logsolr: "Events stored\nin logsolr index"
        logs --> [cn.filebeat]:  ""
        apache -->  [cn.filebeat] : ""
    }

    frame "search.dataone.org" as "search" <<Server>> {
        frame "Apache Logs" as "search.apache" {
            component [Apache Log File] as search.logs <<log>>
        }
        [filebeat] as search.filebeat <<Service>>
        search.logs --> [search.filebeat]:  ""
    }
    
    frame "Log Proc Server" as "logproc" <<Server>> {
        component [Log Stash] <<ELK Stack Service>>
        
        component [Elastic Search] <<ELK Stack Service>>
    }

    component comp2 [
    Metrics Service
    ]
    
    
    ' Define the interactions
    comp1 --> [Log Aggregation]: ""
    TCP_5705 .. [Log Stash] : ""
    [cn.filebeat] ..> TCP_5705 : ""
    [search.filebeat] ..> TCP_5705 : ""
    [Log Stash] --> [Log Stash] : "Filtering and\nSession Calculation"
    [Log Stash] --> [Elastic Search] : ""
    comp2 -right-> [Elastic Search] : "Query for the log records"


The Metrics Service stores and aggregates metrics for datasets in the DataONE federation, and serves them to clients such as MetacatUI. It has three parts. The first is a PostgreSQL database of aggregated citation metrics, then we have an elastic search index that records and aggregates usage metrics such as views and download events, and the third is a REST API that reads the database and returns counts as JSON.

General flow of event information in the DataONE system. Events occur at Member
and Coordinating Nodes and are aggregated by the Log Aggregation process that 
runs within the ``d1-processing`` application. Events are written to both a 
solr index and to JSON format log files. The log files are monitored by 
``filebeat`` and forwarded to a ``logstash`` service. The ``logstash`` service 
applies geocoding, robots identification, and user agent matching before adding 
to an ``elasticseach`` instance.

The code is in two Python packages -- `d1_metrics` and `d1_metrics_service`. `d1_metrics` has the ingestion and aggregation logic. It reads event logs from Elasticsearch (the `eventlog-*` and `identifiers-*` indices), and writes to the database. Its modules include `metricselasticsearch.py`, `manage_es.py`, `es_eventlog_sync.py`, `solrclient.py`, `metricsdatabase.py`, and `common.py`. `d1_metrics_service` has the Falcon app (`app.py`), the metrics reader, the citations manager, PID resolution (`pid_resolution.py`), and the gunicorn config (used for testing).

The eventlog sync job is the core of the portal metrics. For a portal series identifier, it resolves collection PIDs from Solr, matches them against the identifier index, prepares the PIDs that need reindexing, and updates the matching records in the event log index. It also updates the citations table for that series.

Session rules in the Elasticsearch path are fixed. A session ends after more than 600 minutes of inactivity (strict boundary). Failure-tagged events are kept. Bot, crawler, DataONE IP, and administrator-subject events are excluded from read counts. A raw-search wrapper in `d1_metrics` sets a 120-second read timeout for event-log scans without changing the shared Elasticsearch class.

The citation path is separate. A client such as MetacatUI POSTs to the citations endpoint with a submitter, a source publication identifier, and related identifiers with relation types such as `isReferencedBy` or `isCitedBy`. The service queues each record, processes one at a time, fetches the Crossref metadata for the publication, and saves the citation. Source and target identifiers must be in the `doi:10.xxxx/...` form.

Event flow
----------

Events start at Member Nodes and Coordinating Nodes. On the CN, the Log Aggregation process in `d1-processing` writes each event to the `logsolr` index. A copy job runs on the CN and polls logsolr, resuming from the last timestamp in the log file, and writes the new events to those files. Filebeat on the CN watches the log files and ships new events over TCP port 5705 to Logstash on the logproc server.

Logstash does the filtering and tagging before storing those events in the elastic search. It geolocates the IP address, tags DataONE and known robot IPs (`dataone_ip`, `robot_ip`, `ignore_ip`), matches user agents against machine and robot lists (`machine_ua`, `robot_ua`), and removes the location fields. It then writes the events to the `eventlog-*` indices in Elasticsearch. A later step computes sessions and adds a `sessionId` to each event.

For the event format, the Logstash pipeline and the Elasticsearch queries, see [elastic_notes.rst](https://github.com/DataONEorg/metrics-service/blob/main/src/d1_metrics/elastic_notes.rst) in the metrics-service repository.

Event sync job
--------------

The job in [es_eventlog_sync.py](https://github.com/DataONEorg/metrics-service/blob/main/src/d1_metrics/d1_metrics/es_eventlog_sync.py) keeps portal and admin tags current in the Elasticsearch event index. It runs on the logproc server, because it writes to Elasticsearch on `localhost:9200`. It does not copy events from logsolr. It queries Solr on the CN and on the member nodes, finds portals by their Solr label, and resolves each portal's collection PIDs. If the portal's collection has changed since the last run, it updates the citations table in PostgreSQL and tags the matching events with the portal's series ID (`portalIdentifier`). It also tags events from DataONE administrator subjects (`d1_admin_subject`).

Counter code of practice
------------------------

Usage is counted following the [COUNTER Code of Practice](https://peerj.com/preprints/26505) for usage data. DataCite's guide to the same standard is at [COUNTER Code of Practice](https://support.datacite.org/docs/counter-code-of-practice). A view is a `read` event on a metadata object. A download is a `read` event on a data object. The REST API that serves the aggregated metrics is documented in the repository's [d1_metrics_service README](https://github.com/DataONEorg/metrics-service/blob/main/src/d1_metrics_service/README.rst).

Requests and aggregation
------------------------

MetacatUI and other clients send requests to the metrics REST API, which reads the aggregated metrics database and returns counts as JSON. Before counts are returned, read events are filtered: bot, crawler, DataONE IP, and administrator-subject events are excluded from read counts, while failure-tagged events are kept. Views and downloads are then counted as described above. MN-level metrics are aggregated by the `authoritativeMN` field from Solr. Portal metrics are aggregated by portal label. The sync job tags each portal's events with its series ID, so portal counts come from those tagged events.

Deployment process
------------------

Deploying the Metrics Service follows four steps:

1. Cut a new tag in the repository.
2. Pull the latest tag/release from GitHub.
3. Update the virtualenv to match the latest release.
4. Restart Apache.

Deployments
-----------

- **Production:** `logproc-stage-ucsb-1.test.dataone.org`
  - also aliased as `metrics.dataone.org`
- **Dev / Test:** `logproc-stage-ucsb-1.test.dataone.org/test/metrics`
