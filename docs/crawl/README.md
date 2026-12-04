Crawl
=============

Common Crawl.

## Resources

Common Crawl provides several datasets and tools for accessing, querying, and analyzing its web archives.

### Official Documentation

| Resource | Description |
|---|---|
| [Common Crawl Overview](https://commoncrawl.org/overview) | Overview of the Common Crawl corpus, datasets, and infrastructure. |
| [Get Started](https://commoncrawl.org/get-started) | Instructions for accessing and downloading crawl data. |
| [URL Index](https://commoncrawl.org/url-index) | Query the crawl archive using a columnar Apache Parquet index. |
| [CDXJ Index](https://index.commoncrawl.org/) | Search archived URLs and locate their corresponding WARC records. |
| [Data Bucket](https://data.commoncrawl.org/) | Public HTTP access to Common Crawl archive files. |
| [Web Graphs](https://commoncrawl.org/web-graphs) | Host-level and domain-level hyperlink graph datasets. |
| [Crawl Statistics](https://commoncrawl.org/crawl-statistics) | Statistics and metadata about individual crawl releases. |

### Data Formats

| Format | Description | Primary Use |
|---|---|---|
| **URL Index** | Columnar index of crawled URLs and associated metadata, stored in Parquet. | Bulk URL and domain discovery, filtering, and analysis. |
| **CDXJ** | Line-oriented index containing URL records and references to archived content. | URL lookup and retrieval of individual archived records. |
| **WAT** | JSON metadata extracted from WARC records, including HTTP headers, HTML titles, and outgoing links. | Link extraction and website relationship discovery. |
| **WARC** | Raw web archive records containing HTTP requests, responses, headers, and page content. | Retrieving and processing original archived page content. |
| **WET** | Plaintext extracted from crawled HTML pages. | Text analysis and content classification. |
| **Web Graph** | Host-level and domain-level hyperlink relationships with graph metrics. | Analyzing website connectivity and discovering related domains. |

### Tools and Code

- [Common Crawl GitHub](https://github.com/commoncrawl) — Official repositories and processing examples.
- [cc-index-table](https://github.com/commoncrawl/cc-index-table) — Tools and code for building the columnar URL Index.
- [cc-pyspark](https://github.com/commoncrawl/cc-pyspark) — Examples for processing Common Crawl datasets with Apache Spark.
- [Whirlwind Tour](https://commoncrawl.org/blog) — Practical examples and tutorials for working with Common Crawl data.

### Access Endpoints

- **Archive files:** `https://data.commoncrawl.org/`
- **CDXJ Index API:** `https://index.commoncrawl.org/`
- **AWS S3 bucket:** `s3://commoncrawl/`
- **URL Index Parquet files:** `s3://commoncrawl/cc-index/table/cc-main/warc/`

Common Crawl data is publicly accessible. It can be processed directly in AWS or accessed over HTTP without downloading the entire archive.

