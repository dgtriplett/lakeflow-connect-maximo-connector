# Contributing to Maximo PySpark Connector

Thank you for your interest in contributing! This document provides guidelines and instructions for contributing to the project.

## Getting Started

### Prerequisites

- Python 3.9-3.12
- Apache Spark 4.0+
- Git
- Java 17+ (for Spark)

### Development Setup

1. **Fork and Clone**

```bash
# Fork the repository on GitHub, then:
git clone https://github.com/YOUR_USERNAME/maximo-pyspark-connector.git
cd maximo-pyspark-connector
```

2. **Create a Virtual Environment**

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. **Install Development Dependencies**

```bash
pip install -e ".[dev]"
```

4. **Create a Branch**

```bash
git checkout -b feature/your-feature-name
```

## Development Workflow

### Code Style

We use the following tools to maintain code quality:

- **Black**: Code formatting
- **Ruff**: Linting
- **MyPy**: Type checking

Run formatters and linters:

```bash
# Format code
black .

# Check linting
ruff check .

# Fix linting issues automatically
ruff check --fix .

# Type checking
mypy maximo_connector --ignore-missing-imports
```

### Testing

We use `pytest` for testing. Write tests for all new features and bug fixes.

#### Running Tests

```bash
# Run all tests
pytest tests/

# Run with coverage
pytest tests/ --cov=maximo_connector --cov-report=term

# Run specific test file
pytest tests/test_datasource.py

# Run specific test
pytest tests/test_datasource.py::TestMaximoDataSource::test_name
```

#### Writing Tests

Place tests in the `tests/` directory. Follow these conventions:

- Test files: `test_*.py`
- Test classes: `Test*`
- Test methods: `test_*`

Example:

```python
import pytest
from maximo_connector import MaximoDataSource

class TestMaximoDataSource:
    def test_name(self):
        """Test that data source name is correct."""
        ds = MaximoDataSource(spark=None, options={})
        assert ds.name() == "maximo"
```

### Integration Tests

Integration tests require a real Maximo instance. They are skipped by default.

To run integration tests:

```bash
export MAXIMO_INTEGRATION_TEST=1
export MAXIMO_URL="https://your-test-instance.com"
export MAXIMO_USERNAME="test_user"
export MAXIMO_PASSWORD="test_password"

pytest tests/test_integration.py
```

## Making Changes

### Adding Features

1. **Create an issue** describing the feature
2. **Discuss** the implementation approach
3. **Implement** the feature with tests
4. **Update documentation** as needed
5. **Submit a pull request**

### Fixing Bugs

1. **Create an issue** describing the bug
2. **Write a failing test** that reproduces the bug
3. **Fix the bug**
4. **Verify** the test now passes
5. **Submit a pull request**

### Documentation

Documentation is written in Markdown and built with MkDocs.

#### Building Documentation Locally

```bash
# Install documentation dependencies
pip install mkdocs mkdocs-material pymdown-extensions

# Serve documentation locally
mkdocs serve

# Build documentation
mkdocs build
```

Visit `http://127.0.0.1:8000` to view the documentation.

#### Documentation Structure

```
docs/
├── index.md
├── getting-started/
│   ├── installation.md
│   ├── quickstart.md
│   └── configuration.md
├── usage/
│   └── ...
├── examples/
│   └── ...
└── api/
    └── ...
```

## Pull Request Process

1. **Update Tests**: Ensure all tests pass
2. **Update Documentation**: Update relevant documentation
3. **Update Changelog**: Add entry to `CHANGELOG.md`
4. **Commit Message**: Use clear, descriptive commit messages
5. **Push**: Push your branch to your fork
6. **Create PR**: Create a pull request to the main repository

### PR Guidelines

- **Title**: Clear, concise description of changes
- **Description**: Explain what, why, and how
- **Link Issues**: Reference related issues
- **Tests**: Ensure all tests pass
- **Documentation**: Update if needed

Example PR description:

```markdown
## Description
Adds support for custom object structures beyond MXWODETAIL.

## Changes
- Added `maximo.objectstructure` configuration option
- Updated documentation with examples
- Added tests for custom object structures

## Related Issues
Closes #123

## Testing
- [x] Unit tests pass
- [x] Integration tests pass
- [x] Documentation builds successfully
```

## Code Review

All submissions require review. We use GitHub pull requests for this purpose.

### Review Criteria

- Code quality and style
- Test coverage
- Documentation completeness
- Performance considerations
- Security implications

## Commit Guidelines

Use clear, descriptive commit messages:

```
feat: add support for custom object structures
fix: handle null datetime values correctly
docs: update configuration examples
test: add integration tests for filtering
refactor: simplify query parameter building
```

### Commit Message Format

```
<type>: <subject>

<body>

<footer>
```

Types:
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation changes
- `test`: Test additions/changes
- `refactor`: Code refactoring
- `perf`: Performance improvements
- `chore`: Build/tooling changes

## Community

### Code of Conduct

Be respectful and inclusive. We want to foster a welcoming community.

### Getting Help

- **Issues**: Open an issue for bugs or features
- **Discussions**: Use GitHub Discussions for questions
- **Email**: Contact maintainers for sensitive issues

## Release Process

Releases are managed by maintainers:

1. Update version in `pyproject.toml`
2. Update `CHANGELOG.md`
3. Create a git tag
4. Build and publish to PyPI
5. Create GitHub release

## License

By contributing, you agree that your contributions will be licensed under the Apache License 2.0.

## Recognition

Contributors will be recognized in:
- README.md
- Release notes
- Documentation

Thank you for contributing! 🎉

