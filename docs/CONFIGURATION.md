**Table of Contents**
- [Examples](#examples)
- [Configuring Peer To Peer Download](#configuring-peer-to-peer-download)
  - [Tracker Peer TTL](#tracker-peer-ttl)
  - [Bandwidth](#bandwidth)
  - [Connection Limits](#connection-limits)
  - [Seeder TTI](#seeder-tti)
  - [Torrent TTI On Disk](#torrent-tti-on-disk)
- [Configuring Hash Ring](#configuring-hash-ring)
  - [Active Health Check](#active-health-check)
  - [Passive Health Check](#passive-health-check)
- [Configuring Storage Backend For Origin And Build-Index](#configuring-storage-backend-for-origin-and-build-index)
  - [Read-Only Registry Backend](#read-only-registry-backend)
  - [Name Path](#name-path)
  - [S3 Backend](#s3-backend)
  - [GCS Backend](#gcs-backend)
  - [HDFS Backend](#hdfs-backend)
  - [Read-Only HTTP Backend](#read-only-http-backend)
  - [Bandwidth on Origin](#bandwidth-on-origin)

# Examples

Here are some example configuration files we used for dev cluster (which can be started by running
`make devcluster`).

They are split into a base.yaml that contains configs that we have been using for test, development
and production, and a development.yaml that contains configs specifically needed for starting dev
cluster using Docker-for-Mac, and need to updated for production setups.

- Origin
  - [base.yaml](https://github.com/uber/kraken/blob/master/config/origin/base.yaml)
  - [development.yaml](https://github.com/uber/kraken/blob/master/examples/devcluster/config/origin/development.yaml)

- Tracker
  - [base.yaml](https://github.com/uber/kraken/blob/master/config/tracker/base.yaml)
  - [development.yaml](https://github.com/uber/kraken/blob/master/examples/devcluster/config/tracker/development.yaml)

- Build-index
  - [base.yaml](https://github.com/uber/kraken/blob/master/config/build-index/base.yaml)
  - [development.yaml](https://github.com/uber/kraken/blob/master/examples/devcluster/config/build-index/development.yaml)

- Proxy
  - [base.yaml](https://github.com/uber/kraken/blob/master/config/proxy/base.yaml)
  - [development.yaml](https://github.com/uber/kraken/blob/master/examples/devcluster/config/proxy/development.yaml)

- Agent
  - [base.yaml](https://github.com/uber/kraken/blob/master/config/agent/base.yaml)
  - [development.yaml](https://github.com/uber/kraken/blob/master/examples/devcluster/config/agent/development.yaml)

More in [examples/devcluster/README.md](https://github.com/uber/kraken/blob/master/examples/devcluster/README.md)

# Configuring Peer To Peer Download

Kraken's peer-to-peer network consists of agents, origins and trackers. Origins are special dedicated peers that seed data from a storage backend (HDFS, S3, etc). Agents are peers that download from each other and from origins. Agents periodically announce each torrent they are currently downloading to tracker, and in return, receive a list of peers that are also seeding the same torrent. More details in [ARCHITECTURE.md](ARCHITECTURE.md)

## Tracker Peer TTL

>tracker.yaml
>```yaml
>peerstore:
>   redis:
>     peer_set_window_size: 1h
>     max_peer_set_windows: 5
>```
As peers announce periodically to a tracker, the tracker stores the announce requests into several time window bucket.
Each announce request expires in `peer_set_window_size * max_peer_set_windows` time.

Then, the tracker returns a random set of peers selecting from `max_peer_set_windows` number of time bucket.

## Announce Interval `TODO(evelynl94)`

## Bandwidth

Download and upload bandwidths are configurable to prevent peers from saturating the host network.
>agent.yaml/origin.yaml
>```yaml
>scheduler:
>   conn:
>     bandwidth:
>       enable: true
>       egress_bits_per_sec: 1677721600  # 200*8 Mbit
>       ingress_bits_per_sec: 2516582400 # 300*8 Mbit
>```

## Connection Limits

Number of connections per torrent can be limited by:
>agent.yaml/origin.yaml
>```yaml
>scheduler:
>   connstate:
>     max_open_conn: 10
>```
There is no limit on number of torrents a peer can download simultaneously.

## Pipeline limit `TODO(evelynl94)`

## Seeder TTI

SeederTTI (time-to-idle) is the duration a completed torrent will exist without being read from before being removed from in-memory archive.
>agent.yaml/origin.yaml
>```yaml
>scheduler:
>   seeder_tti: 5m
>```
However, until it is deleted by periodic storage purge, completed torrents will remain on disk and can be re-opened on another peer's request.

## Torrent TTI On Disk

Both agents and origins can be configured to cleanup idle torrents on disk periodically.
>agent.yaml/origin.yaml
>```yaml
>store:
>   cache_cleanup:
>     tti: 6h
>   download_cleanup:
>     tti: 6h
>```

For origins, the number of files can also be limited as origins are dedicated seeders and hence normally caches files on disk for longer time.
>origin.yaml
>```yaml
>store:
>   capacity: 1000000
>
>```

# Configuring Hash Ring

Both origin and tracker clusters are self-healing hash rings and both can be represented by either a dns name or a static list of hosts.

We use rendezvous hashing for constructing ring membership.

Take an origin cluster for example:
>origin-static-hosts.yaml
>```yaml
>hashring:
>   max_replica: 2
>cluster:
>   hosts:
>     static:
>     - origin1:15002
>     - origin2:15002
>     - origin3:15002
>```
>origin-dns.yaml
>```yaml
>hashring:
>   max_replica: 2
>cluster:
>   hosts:
>     dns: origin.example.com:15002
>```

## Health Check For Hash Rings

When a node in the hash ring is considered as unhealthy, the ring client will route requests to the next healthy node with the highest score. There are two ways to do health check:

### Active Health Check

Origins do health check for each other in the ring as the cluster is usually smaller.
>origin.yaml
>```yaml
>cluster:
>   healthcheck:
>     filter:
>       fails: 3
>       passes: 2
>     monitor:
>       interval: 30s
Above configures health check ping from one origin to others every 30 seconds. If 3 or more consecutive health checks fail for an origin, it is marked as unhealthy. Later, if 2 or more consecutive health checks succeed for the same origin, it is marked as healthy again. Initially, all hosts are healthy.

### Passive Health Check

Agents health checks tracker, piggybacking on the announce requests.
>agent.yaml
>```yaml
>tracker:
>   cluster:
>     healthcheck:
>       fails: 3
>       fail_timeout: 5m
>```
As shown in this example, if 3 announce requests to one tracker fail with network error within 5 minutes, the host is marked as unhealthy for 5 minutes. The agent will not send requests to this host until after timeout.

# Configuring Storage Backend For Origin And Build-Index

Storage backends are used by Origin and Build-Index for data persistence. Kraken has support for S3, GCS, ECR, HDFS, http (readonly), and Docker Registry (readonly) as [backends](https://github.com/uber/kraken/tree/master/lib/backend).

Multiple backends can be used at the same time, configured based on namespaces of requested blob and tag  (for docker images, that means the part of image name before ":").

Example origin config that uses multiple backends:

>origin.yaml
>```yaml
>backends:
> - namespace: library/.*
>    backend:
>      registry_blob:
>        address: index.docker.io
>        timeout: 60s
>        security:
>          basic:
>            username: ""
>            password: ""
> - namespace: test-domain/.*
>    backend:
>      http:
>        download_url: http://test-domain:9000/download?sha256=%s
>        download_backoff:
>          enabled: true
> - namespace: ecr-images/.*
>   backend:
>     registry_tag:
>       address: 123456789012.dkr.ecr.<region>.amazonaws.com
>       security:
>         credsStore: 'ecr-login'
> - namespace: s3-images/.*
>   backend:
>     s3:
>       region: us-west-1
>       bucket: test-bucket
>       root_directory: /test-bucket/kraken/default/
>       name_path: sharded_docker_blob
>       username: kraken-user
> - namespace: minio-images/.*
>   backend:
>     s3:
>       region: us-east-1
>       bucket: self-hosted-bucket
>       root_directory: /kraken/default/
>       name_path: sharded_docker_blob
>       username: minio-user
>       endpoint: http://172.17.0.1:9000
>       disable_ssl: true
>       force_path_style: true
>   bandwidth:
>     enable: true
> - namespace: gcs-images/.*
>   backend:
>     gcs:
>       username: kraken-user
>       bucket: test-bucket
>       root_directory: /test-bucket/kraken/default/
>       name_path: sharded_docker_blob
>   bandwidth:
>     enable: true
>
>auth:
>  s3:
>    kraken-user:
>      s3:
>        aws: kraken-user
>        aws_access_key_id: <keyid>
>        aws_secret_access_key: <key>
>    minio-user:
>      s3:
>        aws: minio-user
>        aws_access_key_id: <keyid>
>        aws_secret_access_key: <key>
>  gcs:
>    kraken-user:
>      gcs:
>        access_blob: <service_account_key>

## Read-Only Registry Backend

Two backends read from an existing Docker registry. Both are read-only: uploads and listing return "not supported", so push images to the registry directly.

- `registry_blob` (used by origin) downloads a blob from `<address>/v2/<namespace>/blobs/sha256:<digest>`, and tries the `manifests` endpoint for the same digest only if the blob lookup returns HTTP 404. The namespace of the request is used as the repository name, so it has to match the repository name on the registry.
- `registry_tag` (used by build-index) resolves a tag with `<address>/v2/<repo>/manifests/<tag>`. Tag names must be in `repo:tag` form.

Both backends have three configuration fields:

- `address`: registry host and port.
- `timeout`: timeout for `registry_blob` downloads, 60s by default. It currently only applies to `registry_blob` download requests.
- `security`: a `security.Config` with the TLS and authentication settings for the registry, as shown in the example below.

For example, a `security` block using basic authentication:

>origin.yaml/build-index.yaml
>```yaml
>security:
>  basic:
>    username: <username>
>    password: <password>
>```

Authentication is only attempted when `basic` or `credsStore` is set, and TLS is not disabled (tls.client.disabled). It handles both basic auth and token challenges.

For simple local testing with an insecure registry (assuming it listens on `host.docker.internal:5000`), you can configure the backend for origin and build-index accordingly:

>origin.yaml
>```yaml
>backends:
>  - namespace: .*
>    backend:
>      registry_blob:
>        address: host.docker.internal:5000
>        security:
>          tls:
>            client:
>              disabled: true
>```

>build-index.yaml
>```yaml
>backends:
>  - namespace: .*
>    backend:
>      registry_tag:
>        address: host.docker.internal:5000
>        security:
>          tls:
>            client:
>              disabled: true
>```

## Name Path

The S3, GCS and HDFS backends store data under `root_directory`, which must be an absolute path. The `name_path` field is required and decides how a blob or tag name maps to a path under `root_directory`:

- `sharded_docker_blob`: for blobs (origin). A digest `<hex>` is stored at `<root_directory>/docker/registry/v2/blobs/sha256/<first 2 chars of hex>/<hex>/data`, which is the Docker registry storage layout.
- `docker_tag`: for tags (build-index). A tag `repo:tag` is stored at `<root_directory>/docker/registry/v2/repositories/<repo>/_manifests/tags/<tag>/current/link`, which is also the Docker registry storage layout.
- `identity`: a name is stored at `<root_directory>/<name>`.

Because the layouts match a Docker registry that uses the same storage, Kraken can read from that registry's bucket or directory directly.

## S3 Backend

The `s3` backend reads and writes blobs or tags in an S3 bucket. You can also use it with S3-compatible storage such as MinIO by setting `endpoint`. It supports download, upload and listing.

Configuration fields:

- `username` (required): selects credentials from the `auth.s3` section, as shown in the example above.
- `region` (required): the AWS region of the bucket.
- `bucket` (required): the bucket name.
- `root_directory` (required): absolute path prefix inside the bucket.
- `name_path` (required): see [Name Path](#name-path).
- `endpoint`: custom S3 endpoint, for S3-compatible storage. When this is empty, the AWS default is used.
- `disable_ssl`: use plain HTTP to talk to `endpoint`.
- `force_path_style`: use path-style addressing (`<endpoint>/<bucket>/<key>`) instead of virtual-hosted style. This is usually needed for MinIO.
- `upload_part_size` / `download_part_size`: multipart part size in bytes, 64MB by default.
- `upload_concurrency` / `download_concurrency`: number of concurrent multipart workers, 10 by default.
- `list_max_keys`: max keys returned per list page, 250 by default.
- `buffer_guard`: max size of the in-memory buffer used when downloading to a destination that does not support random-access writes, 10MB by default.

Credentials are configured under `auth.s3.<username>.s3`, using the fields `aws_access_key_id`, `aws_secret_access_key` and optionally `aws_session_token`.

## GCS Backend

The `gcs` backend reads and writes blobs or tags in a Google Cloud Storage bucket. It supports download, upload and listing.

Configuration fields:

- `username` (required): selects credentials from the `auth.gcs` section, as shown in the example above.
- `bucket` (required): the bucket name.
- `root_directory` (required): absolute path prefix inside the bucket.
- `name_path` (required): see [Name Path](#name-path).
- `upload_part_size`: upload chunk size in bytes, 64MB by default.
- `list_max_keys`: max keys returned per list page, 250 by default.
- `buffer_guard`: max size of the in-memory download buffer, 10MB by default.

Credentials are configured under `auth.gcs.<username>.gcs.access_blob`. The value is the JSON content of a service account key.

## HDFS Backend

The `hdfs` backend reads and writes blobs or tags in HDFS through the WebHDFS REST API. It supports download, upload and listing, but listing does not support pagination. Uploads are first written to a scratch directory, then moved to their final path, so a partial upload never shows up as a complete blob.

>origin.yaml
>```yaml
>backends:
>  - namespace: .*
>    backend:
>      hdfs:
>        namenodes:
>          - namenode1:50070
>          - namenode2:50070
>        username: kraken
>        root_directory: /infra/dockerRegistry/
>        name_path: sharded_docker_blob
>```

Configuration fields:

- `namenodes` (required): list of `host:port` WebHDFS addresses. They are tried in order until one succeeds. Requests are sent over plain HTTP.
- `username`: sent as the WebHDFS `user.name` parameter.
- `root_directory`: absolute path prefix, `/infra/dockerRegistry/` by default.
- `name_path` (required): see [Name Path](#name-path).
- `upload_directory`: scratch directory for uploads, relative to `root_directory`, `_uploads` by default.
- `list_concurrency`: number of goroutines used for listing, 16 by default.
- `webhdfs.buffer_size`: transfer block size, 64MB by default.
- `webhdfs.buffer_guard`: max size of the in-memory buffer used when uploading from a source that is not seekable, 10MB by default.

## Read-Only HTTP Backend

The `http` backend downloads blobs from a generic HTTP server. It is read-only: uploads and listing return "not supported". Stat always succeeds, so the existence of a blob is only checked when it is downloaded.

Configuration fields:

- `download_url`: URL with a single `%s` format specifier, which is replaced with the blob name (the sha256 hex digest for blobs). For example: `http://test-domain:9000/download?sha256=%s`. A 404 response is treated as "blob not found".
- `download_timeout`: timeout for each download request, 180s by default.
- `download_backoff`: retry settings for failed downloads. Retries are off unless `enabled: true` is set. When retries are on, the defaults are `initial_interval: 2s`, `randomization_factor: 0.05`, `multiplier: 2`, `max_interval: 30s` and `max_retries: 5`.

## Bandwidth on Origin

When transferring data from and to its storage backend, origins can be configured with download and upload bandwidths. This is useful when using cloud storage providers to prevent origins from saturating the network link.
>origin.yaml
>```yaml
>backends:
>  - namespace: .*
>    backend:
>      s3: <omitted>
>    bandwidth:
>      enabled: true
>      egress_bits_per_sec: 8589934592   # 8 Gbit
>      ingress_bits_per_sec: 85899345920 # 10*8 Gbit
>```
