# PySpark Examples

A collection of PySpark examples and tutorials for learning Apache Spark with Python.

## Project Overview

This repository contains various PySpark examples demonstrating fundamental and advanced concepts of Apache Spark using Python. The examples are designed to help users learn how to use Spark for data processing, analysis, and machine learning tasks.

## Project Structure

The project is organized as follows:

- `01_spark_hello_world.py`: Basic introduction to PySpark showing how to create a SparkSession and perform simple RDD operations
- `loan_default_prediction.py`: Machine learning example for loan default prediction using Spark MLlib
- And more examples to be added...

## Prerequisites

- Python 3.7 or higher
- Apache Spark 3.x or higher (PySpark 4.0.1 is included in the virtual environment)
- Java 8 or higher
- Virtual environment (recommended)

## Setup Instructions

1. Clone this repository:

```bash
git clone <repository-url>
cd python_pyskark_examples
```

2. (Optional) Create a virtual environment:

```bash
python -m venv .venv
```

3. Activate the virtual environment:

   - On Windows:
   ```bash
   .venv\Scripts\activate
   ```
   
   - On macOS/Linux:
   ```bash
   source .venv/bin/activate
   ```

4. Install required dependencies:

```bash
pip install -r requirements.txt
```

## Usage

To run any of the example scripts, use the following command:

```bash
python <script_name.py>
```

For example:

```bash
python 01_spark_hello_world.py
```

## Examples Description

### 01_spark_hello_world.py
This script demonstrates the basic concepts of PySpark including:
- Creating a SparkSession
- Setting log levels
- Creating and manipulating RDDs
- Basic RDD operations (parallelize, collect)

### loan_default_prediction.py
This script shows how to use PySpark MLlib for machine learning tasks:
- Data generation for loan applications
- Feature engineering
- Building machine learning pipelines
- Model training and evaluation
- Cross-validation and parameter tuning

## Spark UI

When running Spark applications, you can monitor them using the Spark UI:

1. The UI is typically available at http://localhost:4040
2. It provides information about job progress, task execution, and resource utilization
3. The UI remains available until the SparkContext is stopped

## Troubleshooting

### Common Issues

1. **Java not found**: Ensure Java is installed and JAVA_HOME is properly set
2. **Memory issues**: Adjust the memory configuration in the SparkSession builder
3. **Py4J errors**: Make sure PySpark and Java versions are compatible

## Contributing

Contributions are welcome! If you have any examples or improvements to share, please submit a pull request.

## License

This project is open-source and available for educational purposes.