# Installation

## Requirements

Before installing the Maximo PySpark connector, ensure you have:

- **Python**: 3.9, 3.10, 3.11, or 3.12
- **Apache Spark**: 4.0.0 or later (or Databricks Runtime 15.4 LTS+)
- **IBM Maximo**: 7.6+ with REST API enabled
- **Java**: 17 or later (required by Spark)

## Installation Methods

### From PyPI (Recommended)

Install the latest stable release from PyPI:

```bash
pip install maximo-pyspark-connector
```

### From Source

Install from the GitHub repository:

```bash
git clone https://github.com/yourusername/maximo-pyspark-connector.git
cd maximo-pyspark-connector
pip install -e .
```

### Development Installation

For development with testing and linting tools:

```bash
git clone https://github.com/yourusername/maximo-pyspark-connector.git
cd maximo-pyspark-connector
pip install -e ".[dev]"
```

## Verify Installation

Verify the installation by importing the connector:

```python
from maximo_connector import MaximoDataSource
print(f"Maximo connector loaded: {MaximoDataSource.name()}")
```

## Databricks Installation

### Using PyPI

1. In your Databricks workspace, go to **Compute** > Select your cluster
2. Click the **Libraries** tab
3. Click **Install New**
4. Select **PyPI** and enter: `maximo-pyspark-connector`
5. Click **Install**

### Using Notebook

You can also install directly in a notebook:

```python
%pip install maximo-pyspark-connector
```

## Troubleshooting

### Import Errors

If you encounter import errors, ensure PySpark 4.0+ is installed:

```bash
pip install pyspark>=4.0.0
```

### Java Version Issues

Spark 4.0 requires Java 17+. Check your Java version:

```bash
java -version
```

If you need to install Java 17:

**Ubuntu/Debian:**
```bash
sudo apt update
sudo apt install openjdk-17-jdk
```

**macOS (with Homebrew):**
```bash
brew install openjdk@17
```

### Connection Issues

If you have trouble connecting to Maximo:

1. Verify the Maximo URL is correct and accessible
2. Check that REST API is enabled on your Maximo instance
3. Verify your credentials are correct
4. Check network/firewall settings

## Next Steps

- [Quick Start Guide](quickstart.md)
- [Configuration Options](configuration.md)
- [Usage Examples](../examples/outage-restoration.md)

