#!/usr/bin/env python3
"""
Project structure verification script.
Run this to verify all required files are present and properly configured.
"""

import os
import sys
from pathlib import Path


def check_file_exists(filepath, description):
    """Check if a file exists."""
    if os.path.exists(filepath):
        print(f"✅ {description}: {filepath}")
        return True
    else:
        print(f"❌ MISSING {description}: {filepath}")
        return False


def verify_project_structure():
    """Verify the project has all required files."""
    
    print("=" * 80)
    print("IBM MAXIMO PYSPARK CONNECTOR - PROJECT VERIFICATION")
    print("=" * 80)
    
    # Go up one level from scripts/ to project root
    project_root = Path(__file__).parent.parent
    all_good = True
    
    # Core files
    print("\n📦 Core Package Files:")
    all_good &= check_file_exists(project_root / "maximo_connector" / "__init__.py", "Package init")
    all_good &= check_file_exists(project_root / "maximo_connector" / "datasource.py", "DataSource implementation")
    
    # Configuration files
    print("\n⚙️  Configuration Files:")
    all_good &= check_file_exists(project_root / "pyproject.toml", "PyProject config")
    all_good &= check_file_exists(project_root / ".gitignore", "Git ignore")
    all_good &= check_file_exists(project_root / "LICENSE", "License")
    all_good &= check_file_exists(project_root / "README.md", "README")
    all_good &= check_file_exists(project_root / "CHANGELOG.md", "Changelog")
    all_good &= check_file_exists(project_root / "CONTRIBUTING.md", "Contributing guide")
    
    # Test files
    print("\n🧪 Test Files:")
    all_good &= check_file_exists(project_root / "tests" / "__init__.py", "Tests init")
    all_good &= check_file_exists(project_root / "tests" / "conftest.py", "Pytest config")
    all_good &= check_file_exists(project_root / "tests" / "test_datasource.py", "Unit tests")
    all_good &= check_file_exists(project_root / "tests" / "test_integration.py", "Integration tests")
    
    # Example files
    print("\n📝 Example Files:")
    examples = [
        "basic_example.py",
        "outage_restoration.py",
        "preventive_maintenance.py",
        "advanced_filtering.py",
        "databricks_integration.py",
        "cost_analysis.py",
        "streaming_example.py"
    ]
    for example in examples:
        all_good &= check_file_exists(project_root / "examples" / example, f"Example: {example}")
    
    # Documentation files
    print("\n📚 Documentation Files:")
    all_good &= check_file_exists(project_root / "mkdocs.yml", "MkDocs config")
    all_good &= check_file_exists(project_root / "docs" / "index.md", "Docs index")
    all_good &= check_file_exists(project_root / "docs" / "getting-started" / "installation.md", "Installation guide")
    all_good &= check_file_exists(project_root / "docs" / "getting-started" / "quickstart.md", "Quickstart guide")
    all_good &= check_file_exists(project_root / "docs" / "getting-started" / "configuration.md", "Configuration guide")
    all_good &= check_file_exists(project_root / "docs" / "api" / "datasource.md", "API: DataSource")
    all_good &= check_file_exists(project_root / "docs" / "api" / "reader.md", "API: Reader")
    
    # GitHub workflows
    print("\n🔧 GitHub Workflows:")
    all_good &= check_file_exists(project_root / ".github" / "workflows" / "tests.yml", "Tests workflow")
    all_good &= check_file_exists(project_root / ".github" / "workflows" / "docs.yml", "Docs workflow")
    
    # Summary
    print("\n" + "=" * 80)
    if all_good:
        print("✅ PROJECT VERIFICATION COMPLETE - ALL FILES PRESENT")
        print("=" * 80)
        return 0
    else:
        print("❌ PROJECT VERIFICATION FAILED - SOME FILES MISSING")
        print("=" * 80)
        return 1


if __name__ == "__main__":
    sys.exit(verify_project_structure())

