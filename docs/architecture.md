# Architecture

```mermaid
flowchart LR
    subgraph Ingestion
        SR[(Schema Registry<br/>sales_transaction.avsc)]
        P[Producer<br/>generate_events.py] -->|Avro-encoded events| K[(Kafka topic:<br/>sales_transactions)]
        P -.registers/validates.-> SR
    end

    subgraph Processing
        K --> C[Consumer<br/>consume_and_aggregate.py]
        C -.validates against.-> SR
        C -->|validate, dedup| RS[(raw_sales)]
        C -->|tumbling windows<br/>1-min / 5-min| KPI1[(sales_kpis_1min)]
        C --> KPI5[(sales_kpis_5min)]
    end

    subgraph Storage["PostgreSQL: sales_analytics"]
        RS
        KPI1
        KPI5
        V1[[revenue_by_region_live]]
        V2[[top_products_today]]
        V3[[hourly_revenue_trend]]
        RS --> V1
        RS --> V2
        RS --> V3
    end

    subgraph Visualization
        KPI1 --> PBI[Power BI<br/>DirectQuery / Import]
        V1 --> PBI
        V2 --> PBI
        V3 --> PBI
        KPI1 -.optional push.-> PUSH[push_to_powerbi.py] -.REST API.-> PBIStream[Power BI<br/>Streaming Dataset]
    end
```

Note: `docs/architecture.png` was intentionally replaced with this Mermaid source — it renders natively on GitHub without checking in a binary image, and stays in sync with the pipeline as it evolves. Export a PNG with `mmdc -i docs/architecture.md -o docs/architecture.png` if a static image is needed for slides.
