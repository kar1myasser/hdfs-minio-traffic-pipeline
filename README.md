# HDFS-MinIO Traffic Pipeline

A comprehensive big data analytics project analyzing the impact of weather conditions on urban traffic patterns in London using a modern data lakehouse architecture.

## 🏗️ Architecture

This project implements a **Medallion Architecture** (Bronze → Silver → Gold) using:

- **Storage**: MinIO (S3-compatible object storage) + HDFS
- **Processing**: Python, Pandas, PySpark
- **Orchestration**: Docker Compose
- **Analytics**: Factor Analysis, Monte Carlo Simulation

## 📊 Project Structure

```
├── data/
│   ├── raw/           # Bronze layer - raw datasets
│   ├── silver/        # Silver layer - cleaned & merged data
│   └── gold/          # Gold layer - analytical results
├── notebooks/
│   ├── data_generation.py          # Synthetic data generation
│   ├── Data cleaning.ipynb         # ETL pipeline
│   ├── factor_analysis.ipynb       # Statistical analysis
│   └── monte_carlo.ipynb           # Risk simulation
├── documents/
│   └── Technical_Report.md         # Full project documentation
├── docker-compose.yml              # Infrastructure setup
└── hadoop.env                      # Hadoop configuration
```

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- Jupyter Notebook

### Installation

1. **Clone the repository**
   ```bash
   git clone https://github.com/YOUR_USERNAME/hdfs-minio-traffic-pipeline.git
   cd hdfs-minio-traffic-pipeline
   ```

2. **Start the infrastructure**
   ```bash
   docker-compose up -d
   ```

3. **Verify services are running**
   ```bash
   docker ps
   ```

   Services available:
   - MinIO UI: http://localhost:9001 (minioadmin/minioadminpassword)
   - Hadoop NameNode: http://localhost:9870

4. **Install Python dependencies**
   ```bash
   pip install pandas numpy matplotlib seaborn scikit-learn minio pyarrow
   ```

### Running the Pipeline

1. **Generate synthetic data**
   ```bash
   python notebooks/data_generation.py
   ```

2. **Run data cleaning & ETL**
   ```bash
   jupyter notebook notebooks/Data\ cleaning.ipynb
   ```

3. **Perform factor analysis**
   ```bash
   jupyter notebook notebooks/factor_analysis.ipynb
   ```

4. **Run Monte Carlo simulation**
   ```bash
   jupyter notebook notebooks/monte_carlo.ipynb
   ```

## 📈 Key Features

### Data Pipeline
- ✅ Automated synthetic data generation (5500+ hourly observations)
- ✅ Multi-stage data quality checks
- ✅ Outlier detection and handling
- ✅ Automated upload to MinIO and HDFS

### Analytics
- 🔬 **Factor Analysis**: Identifies 3 key latent factors affecting traffic
- 📊 **Weather Impact Ranking**: Quantifies which weather variables matter most
- 🎲 **Monte Carlo Simulation**: Risk assessment for traffic disruptions
- 📉 **Visualization**: Correlation matrices, factor loadings, risk distributions

## 🎯 Key Findings

- **Most impactful weather variable**: Identified through factor analysis
- **3 latent factors** explain traffic-weather relationships
- **Risk quantification**: Monte Carlo simulation provides probabilistic forecasts

## 📂 Data Layers

| Layer | Location | Description |
|-------|----------|-------------|
| **Bronze** | `minio_data/bronze/` | Raw, unprocessed data |
| **Silver** | `minio_data/silver/` | Cleaned, validated, merged datasets |
| **Gold** | `minio_data/gold/` | Analytical outputs, reports, visualizations |

## 🛠️ Technology Stack

- **Languages**: Python 3.13
- **Libraries**: Pandas, NumPy, Scikit-learn, Matplotlib, Seaborn
- **Storage**: MinIO (S3), Hadoop HDFS
- **Containers**: Docker, Docker Compose
- **Notebooks**: Jupyter

## 📝 Documentation

See [Technical_Report.md](documents/Technical_Report.md) for comprehensive project documentation including:
- Methodology
- Data schemas
- Analysis results
- Recommendations

## 🤝 Contributing

This is an academic project. For questions or suggestions, please open an issue.

## 📄 License

This project is for educational purposes.

## 👤 Author

Karim - Big Data Analytics Project
