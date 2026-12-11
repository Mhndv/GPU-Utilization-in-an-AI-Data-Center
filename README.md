# GPU Utilization in an AI Data Center
### Generative AI Training vs. Inference | Big Data Analytics

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Google Cloud](https://img.shields.io/badge/Google%20Cloud-Dataproc-4285F4?logo=googlecloud&logoColor=white)
![Jupyter](https://img.shields.io/badge/Jupyter-Notebook-F37626?logo=jupyter&logoColor=white)

A large-scale data analytics project investigating how efficiently Alibaba's AI data center uses its GPU resources across generative AI workloads. The goal is to identify underutilized capacity and support better infrastructure investment, workload allocation and scheduling decisions.

**My role:** I was responsible for the workload utilization analysis (Q1) and GPU model-level analysis (Q2) within a five-person team project for QST843 – Big Data Analytics for Business, completed in December 2026.

## Project at a glance

| Raw data processed | Cleaned GPU pod-hour records | Raw data size | Observation windows |
| :---: | :---: | :---: | :---: |
| 534.8M rows | 39.4M | 27.39 GB | Two 7-day periods |

**Key takeaway:** GPU allocation increased from 89% to 95% as the cluster grew by 38%, but the workloads themselves used much less of their allocated compute. Online inference was the clearest opportunity for further investigation, with average weighted SM utilization of only 10.4%–14.1%.

[View the complete project notebook](QST2-GPU-Utilization-in-an-AI-Data-Center-2026.ipynb) · [Explore the original dataset](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-gpu-v2026)

## Business problem

AI data centers invest heavily in expensive GPU infrastructure. However, a GPU being allocated to a workload does not necessarily mean its compute resources are actively being used.

This project explores a practical business question:

> Should an AI data center invest in more GPUs, or improve the utilization of its existing infrastructure first?

We examined three types of generative AI workloads:

- **Training:** building or updating AI models.
- **Online inference:** serving live user requests, where responsiveness is important.
- **Offline inference:** processing predictions in batches without the same immediate response requirements.

The intended stakeholders are capacity-planning, finance and platform engineering teams.

## My contribution

I focused on determining **which workloads underutilize GPUs and whether the inefficiency is associated with specific hardware models**.

My work included:

- Analyzing large-scale GenAI workload data with PySpark on Google Cloud Dataproc.
- Calculating GPU-hour-weighted SM utilization, allocation share, telemetry coverage and low-utilization rates.
- Comparing training, online inference and offline inference across two observation windows.
- Evaluating GPU models by their absolute contribution to underutilization and their contribution relative to their share of measured GPU-hours.
- Investigating model–workload combinations to identify more actionable optimization opportunities.
- Developing visualizations, including grouped bar charts, a model-level comparison chart and a utilization heatmap.
- Validating results with consistency checks and sensitivity analysis, and translating findings into business recommendations.

### Q1 — How does GPU utilization differ across GenAI workloads?

I compared the workloads using two complementary metrics: GPU-hour-weighted average SM utilization and the proportion of measured GPU-hours below 20% utilization.

| Workload | Weighted utilization: days 0–6 | Weighted utilization: days 178–184 | GPU-hours below 20%: days 0–6 | GPU-hours below 20%: days 178–184 |
| --- | ---: | ---: | ---: | ---: |
| Training | 38.1% | 41.9% | 28.1% | 20.0% |
| Online inference | **10.4%** | **14.1%** | **81.9%** | **75.5%** |
| Offline inference | 28.8% | 37.8% | 30.2% | 26.4% |

<img width="988" height="526" alt="q1-low-utilization" src="https://github.com/user-attachments/assets/74b77674-6934-406f-9125-bab35ce3b149" />

<img width="988" height="526" alt="q1-weighted-utilization" src="https://github.com/user-attachments/assets/0b16d4a4-a2db-4431-8b98-a934ec2f3421" />

**Finding:** Online inference accounted for approximately 37–40% of allocated GenAI GPU-hours but had the lowest average utilization in both periods. More than three-quarters of its measured GPU-hours were below 20% utilization.

**Business implication:** Investigate GPU sharing, request right-sizing and batching for online inference before purchasing additional hardware. Any change must preserve service latency and memory requirements; some spare capacity is intentional.

### Q2 — Is low utilization concentrated on specific GPU models?

A GPU model can contribute a large amount of underutilization simply because it handles a large amount of work. I therefore compared each model's share of low-utilization GPU-hours with its share of all measured GPU-hours.

| Combined share for XPU-E, H20 and L20 | Days 0–6 | Days 178–184 |
| --- | ---: | ---: |
| Low-utilization GPU-hours | 76.6% | 71.1% |
| All measured GPU-hours | 78.7% | 72.0% |
| Difference | −2.1 pp | −0.9 pp |
<img width="1010" height="548" alt="q2-model-concentration" src="https://github.com/user-attachments/assets/750c731b-3995-4537-918c-400aafbd0d2f" />

**Finding:** The three largest contributors to low utilization also handled a similarly large share of the workload. Their absolute contribution was explained largely by volume, rather than disproportionate underutilization.

I then examined GPU models within individual workload categories, requiring at least 10,000 measured GPU-hours and 80% telemetry coverage for a model–workload combination to qualify for comparison.
<img width="1086" height="468" alt="q2-workload-model-heatmap" src="https://github.com/user-attachments/assets/d656d8de-c7b7-4a6f-813c-860d653eee54" />

- Online inference had low-utilization rates of 70–95% across the five GPU models shown in the heatmap.
- A10 and A800 were consistent hotspots, with 84–95% of measured online-inference GPU-hours below 20% across both periods.
- Additional screening identified XPU-D and H20-141GB as combinations worth investigating.
- XPU-A had virtually no utilization telemetry (approximately 0% and 0.06% coverage), making a reliable ranking impossible.

**Business implication:** Prioritize workload-specific optimization over blanket hardware replacement, and improve telemetry coverage before judging poorly measured GPU models.

### Analytical approach and validation

My Q1 and Q2 analysis used a shared Spark aggregation grouped by observation window, workload, GPU model and GenAI request flag. Only the aggregated results were transferred to pandas for further analysis and visualization, avoiding collection of millions of raw pod-hour records into driver memory.

The main metric was calculated as:

```text
Weighted SM utilization (%) =
    100 × SUM(allocated GPU-hours × SM utilization)
          / SUM(measured allocated GPU-hours)
```

Only observations with valid utilization and positive allocated GPU-hours contribute to this average. SM (Streaming Multiprocessor) utilization measures how busy the GPU's compute units are; the cleaned `sm_util` field is already on a 0–1 scale.

To make the analysis reliable, I:

- Used `used_gpu_hours` as the allocation weight rather than treating every pod-hour equally.
- Kept missing utilization as missing, never as zero; separately reported measurement coverage.
- Tested alternative low-utilization thresholds of 10%, 20% and 30%.
- Tested stricter GenAI filtering and the exclusion of utilization readings above 100%.
- Checked that Q1 and Q2 allocation, measurement and low-utilization totals matched and that low-utilization counts increased monotonically with the threshold.

The main workload ranking remained unchanged under the sensitivity checks.

## Full team project — findings

The complete team notebook addresses seven analytical questions. Q1 and Q2 were my individual responsibility; Q3–Q7 are included to show the broader project context.

| Question | Key finding |
| --- | --- |
| Q1. Workload utilization | Online inference had the lowest weighted SM utilization (10–14%). |
| Q2. GPU model efficiency | Low utilization was broadly proportional to measured workload volume; specific workload–model combinations were more actionable. |
| Q3. Daily allocation patterns | 11 of 14 daily allocation peaks occurred during trace hours 1–5; early-hour variability increased in the later window. |
| Q4. Cluster growth | Average online GPU capacity grew from 112.7K to 155.3K GPUs (+38%); allocation rose from 89% to 95%. |
| Q5. Scheduling delays | 92% of low-priority pods requesting 5–8 GPUs waited over a minute, compared with 30% of high-priority pods in the first window. |
| Q6. Predictive modeling | A histogram gradient-boosting classifier achieved ROC-AUC of 0.65 by pod and 0.74 by GPU-hour. Reviewing the highest-risk 20% of GPU-hours captured about 47% of underutilized GPU-hours in the test set. |
| Q7. Capacity and cost modeling | Under modeled utilization targets, consolidation could potentially free 31–58% of GPUs with usable telemetry, worth approximately $575M–$1.1B per year in rental-equivalent value. |

The Q7 dollar figures are scenario estimates, **not realized savings or Alibaba's actual operating costs**. They depend on assumed prices, consolidation feasibility and whether freed GPUs can actually be retired or redeployed.

## Dataset

**Source:** [Alibaba Cluster Trace GPU v2026](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-gpu-v2026)

The full trace covers 185 days and approximately 356 GB. We selected days 0–6 and 178–184 of the hourly pod and server tables, plus the available job execution summary, to compare two periods approximately six months apart.

| Raw table | Records | Description |
| --- | ---: | --- |
| `asi_opensource_pod_hourly` | 483,168,498 | Hourly pod-level resource usage and requests |
| `asi_opensource_server_hourly` | 11,066,976 | Hourly server capacity and GPU hardware information |
| `asi_opensource_job_execution_summary` | 40,522,321 | Execution spans and scheduling information from day 109 onward |
| **Total** | **534,757,795** | **673 files / 27.39 GB** |

## Data engineering pipeline

The team built a shared data preparation and analytics pipeline:

```mermaid
flowchart TD
    A["Alibaba GPU trace<br/>534.8M raw rows"] --> B["Google Cloud Storage<br/>Raw Parquet"]
    B --> C["PySpark / Dataproc<br/>Schema validation and cleaning"]
    C --> D["Cleaned Parquet tables"]
    D --> E["Spark cache<br/>Column pruning and aggregations"]
    E --> F["Q1–Q5<br/>Exploratory analytics"]
    E --> G["Q6<br/>Predictive modeling"]
    E --> H["Q7<br/>Capacity and cost scenarios"]
    F --> I["Business recommendations"]
    G --> I
    H --> I
```

The cleaning stage resolved inconsistent Parquet schemas, retained GPU-requesting pods, preserved missing telemetry, excluded a known missing-request hour (day 5, hour 06) from the relevant metrics, and removed exact duplicate execution records.

Four cleaned tables (`pod_gpu_hourly`, `server_hourly`, `hourly_summary`, `job_spans`) were persisted with Spark's `MEMORY_AND_DISK` storage level. Column pruning and hashed identifiers reduced memory requirements; reusing the cache avoided repeatedly scanning cloud storage.

## Technology stack

| Technology | Purpose |
| --- | --- |
| Python | Data analysis and scripting |
| PySpark / Spark SQL (3.5.3) | Large-scale ETL, aggregation and validation |
| Google Cloud Storage | Raw and cleaned Parquet storage |
| Google Cloud Dataproc | Single-node Spark processing (final run: 16 vCPUs, 64 GB RAM) |
| pandas / NumPy | Analysis of aggregated results |
| Matplotlib | Data visualization |
| scikit-learn | Predictive modeling (team Q6) |
| Jupyter Notebook | Reproducible analysis and documentation |

## Business recommendations

1. **Optimize online inference first:** pilot GPU sharing, request right-sizing and batching on the highest-priority workload–model combinations while monitoring tail latency and memory.
2. **Adopt workload-specific utilization targets:** consider actual compute utilization alongside allocation before approving new GPU purchases.
3. **Improve hardware telemetry:** restore utilization reporting for XPU-A and distinguish missing data from idle hardware.
4. **Improve scheduling and capacity planning:** test multi-GPU job packing and risk-ranked reviews of potentially oversized allocations.
5. **Validate the financial opportunity:** use actual internal GPU costs and establish a retirement or redeployment plan for any recovered capacity.

## Limitations

- Two observation windows cannot establish continuous trends or seasonality.
- Missing SM telemetry limits the comparison, particularly for XPU-A.
- SM utilization is a compute activity proxy, not a direct measure of service quality, GPU memory pressure or business value.
- The analysis identifies associations rather than causal hardware or workload effects.
- Cost estimates use rental-equivalent prices and modeling assumptions; consolidation requires operational validation.

## Repository structure

```text
.
├── README.md
├── QST2-GPU-Utilization-in-an-AI-Data-Center-2026.ipynb
└── assets/
    ├── q1-weighted-utilization.png
    ├── q1-low-utilization.png
    ├── q2-model-concentration.png
    └── q2-workload-model-heatmap.png
```

## Reproducing the analysis

The notebook includes executed outputs, so the results can be reviewed directly on GitHub without downloading the full dataset.

To rerun the analysis:

1. Obtain the required raw data using Alibaba's [official download guide](https://github.com/alibaba/clusterdata/blob/master/cluster-trace-gpu-v2026/docs/data_download.md).
2. Set up a PySpark environment with access to the data. The original project ran on Google Cloud Dataproc with Spark 3.5.3, 16 vCPUs and 64 GB RAM.
3. Install the notebook's Python dependencies (`pandas`, `numpy`, `matplotlib`, `scikit-learn`) in the Spark environment.
4. Update the notebook's bucket and raw/cleaned storage paths in the setup and cleaning sections to point to your own storage, including the Dataproc system-bucket configuration used in the cleaning code.
5. Run Section 2 to build the cleaned Parquet tables, Section 3 to load and cache them, then Sections 4–10 for the seven analytical questions (Sections 4 and 5 contain my contribution).

The original team cloud environment is not included in this repository. The raw dataset and generated Parquet tables are not bundled here due to their size. Refer to the original notebook for detailed assumptions, code and reproducibility notes.

## Contributors

This project was completed as part of **QST843 – Big Data Analytics for Business**, Team 2, December 2026.

- **Muhannad Alsahaf** — Q1: Workload utilization analysis; Q2: GPU model-level analysis
- Roberto Albornoz — Project manager
- Angela Liou
- Max Levin
- Shengqi (Charles) Wei

The full notebook is a collaborative team deliverable. The original dataset belongs to Alibaba; consult its repository for research-use terms and citation guidance. The notebook also contains the team's disclosure of generative AI assistance and validation practices.

## References

- [Alibaba Cluster Trace GPU v2026 — dataset and documentation](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-gpu-v2026)
- [Official dataset schema](https://github.com/alibaba/clusterdata/blob/master/cluster-trace-gpu-v2026/docs/schema.md)
- [Heterogeneity at Hyperscale: Characterization and Scheduling of Large Production AI Clusters at Alibaba (OSDI '26)](https://www.usenix.org/conference/osdi26/presentation/li-suyi)
- [Apache Spark documentation](https://spark.apache.org/docs/3.5.3/)
- [Google Cloud Dataproc documentation](https://cloud.google.com/dataproc/docs)
