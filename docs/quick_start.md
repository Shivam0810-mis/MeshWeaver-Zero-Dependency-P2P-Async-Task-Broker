**# MeshWeaver Quick Start**



**This guide explains how to set up MeshWeaver, validate its configuration, start the application, run the registration demo, and execute the test suite.**



**## 1. Prerequisites**



**- Python 3.11 or newer**

**- Git**

**- A local copy of the MeshWeaver repository**

**- Windows PowerShell or a compatible terminal**



**The core application uses Python standard-library modules. Pytest and pytest-asyncio are required for the project's test suite.**



**## 2. Get the Project**



**Clone the repository:**



**```powershell**

**git clone https://github.com/Shivam0810-mis/MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker.git**

**cd MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker**

**```**



**If the repository is already cloned, open a terminal in its root directory.**



**## 3. Install Testing Dependencies**



**Install the optional test dependencies:**



**```powershell**

**python -m pip install pytest pytest-asyncio**

**```**



**Verify Python:**



**```powershell**

**python --version**

**```**



**## 4. Run the Registration Demo**



**Execute:**



**```powershell**

**python demo\_registration.py**

**```**



**The demo registers tasks with the Broker, retrieves a task by its ID, checks task status and count, and verifies basic input validation.**



**Expected final message:**



**```text**

**All registration checks passed.**

**```**



**This demo uses an in-memory Broker. It demonstrates task registration, not distributed task execution.**



**## 5. Validate the Default Configuration**



**Run:**



**```powershell**

**python -m meshweaver.cli --check**

**```**



**This loads the default configuration, initializes logging and SQLite storage, and then stops the application.**



**Expected success message:**



**```text**

**MeshWeaver configuration and storage check passed.**

**```**



**## 6. Use the Reproducible Demo Configuration**



**The demo configuration is located at:**



**`meshweaver/config/demo\_config.json`**



**It uses a separate SQLite database:**



**`meshweaver\_demo.db`**



**Validate it:**



**```powershell**

**python -m meshweaver.cli --config .\\meshweaver\\config\\demo\_config.json --check**

**```**



**Expected success message:**



**```text**

**MeshWeaver configuration and storage check passed.**

**```**



**The separate database prevents this demo configuration from reusing the default `meshweaver.db` file.**



**## 7. Start the Application**



**Start with the default configuration:**



**```powershell**

**python -m meshweaver.cli**

**```**



**Or use the demo configuration:**



**```powershell**

**python -m meshweaver.cli --config .\\meshweaver\\config\\demo\_config.json**

**```**



**The CLI initializes the application and waits until interrupted.**



**Press `Ctrl+C` to request shutdown.**



**Expected shutdown message:**



**```text**

**MeshWeaver shutdown requested.**

**```**



**## 8. Run the Automated Tests**



**Run the complete test suite:**



**```powershell**

**python -m pytest -q**

**```**



**A verified run on 4 December 2026 reported:**



**- 116 tests passed**

**- 9 subtests passed**

**- 0 failures**

**- 0 errors**



**Test results may change as the project develops.**



**## 9. Check Python Syntax**



**Run:**



**```powershell**

**python -m compileall meshweaver tests worker**

**```**



**This checks Python source files for syntax errors.**



**## 10. Configuration Reference**



**Default configuration:**



**`meshweaver/config/default\_config.json`**



**Demo configuration:**



**`meshweaver/config/demo\_config.json`**



**The configuration contains:**



**| Setting | Purpose |**

**|---|---|**

**| `node\_id` | Configured node identifier |**

**| `host` | Configured host address |**

**| `port` | Configured port |**

**| `peers` | Configured peer list |**

**| `database\_path` | SQLite database path |**

**| `max\_concurrent\_tasks` | Configured task concurrency limit |**

**| `heartbeat\_interval` | Configured heartbeat interval |**

**| `max\_message\_bytes` | Configured message size limit |**

**| `protocol\_version` | Configured protocol version |**



**The presence of host, port, and heartbeat settings does not mean that TCP networking, peer discovery, or heartbeat exchange is active.**



**## 11. Troubleshooting**



**### Configuration file not found**



**Check that the path supplied to `--config` exists and is correct.**



**### Invalid JSON configuration**



**Check the JSON syntax, including commas, quotation marks, and braces.**



**Configuration files should be saved as UTF-8 without a byte-order mark for compatibility with the current configuration loader.**



**### Missing pytest command or module**



**Install the testing dependencies:**



**```powershell**

**python -m pip install pytest pytest-asyncio**

**```**



**### Application does not exit immediately**



**Normal CLI mode waits for an interrupt. Press `Ctrl+C` to request shutdown.**



**### Database file already exists**



**The application may reuse an existing database at the configured path. Use the separate demo database path when you want to keep demo data isolated.**



**## 12. Current Implementation Scope**



**The current CLI startup coordinates configuration loading, logging, SQLite initialization, and Broker initialization.**



**The registration demo verifies in-memory task registration.**



**The CLI does not currently start a TCP listener or provide a complete multi-machine P2P networking workflow. The configured host and port values alone do not establish network communication.**



**Refer to `cli\_and\_operations.md` for additional operational details and `protocol.md` for protocol documentation.**



**---**



**\*\*MeshWeaver - Quick Start Guide\*\***

