# Distributed Meeting Management System (Java & gRPC)

A fault-tolerant distributed system implementation designed to manage meeting schedules across multiple servers. This project implements **Paxos** and **Multi-Paxos** consensus algorithms to ensure state-machine replication and strong consistency in a distributed environment.

**Developed as part of the MSc in Computer Science and Engineering at Instituto Superior Técnico (IST).**

## Key Features
* **Consensus Algorithms:** Custom implementation of Paxos and Multi-Paxos.
* **Fault Tolerance:** The system maintains integrity even if a minority of servers fail.
* **State Machine Replication:** Ensures all active servers maintain consistent state.
* **Communication:** Uses **gRPC** for efficient node-to-node communication.

## Tech Stack
* **Language:** Java 22
* **Build Tool:** Maven 3.8.4
* **Serialization:** Protocol Buffers (protoc 3.12)
* **Environment:** Linux (Ubuntu/Debian distributions recommended)

---

## How to Run

### Requirements
This project is designed to run on **Linux** environments.
* Java JDK 22
* Maven 3.8.4

### Compiling
To compile the project, run the following command in the root directory:
```bash
mvn clean install
```
### Deployment
The system requires 5 active servers to function correctly.

**1. Start Servers:**
Run this command in the `server` directory for each node (0 to 4):
```bash
mvn exec:java -Dexec.args="{port} {id} {scheduler} {max}"
```
2. Start Client: Run this in the app directory to execute transactions:
```bash
mvn exec:java -Dexec.args="{id} {host} {port} {scheduler}"
```
3. Console Management: Use the console to issue configuration changes:
```bash
mvn exec:java -Dexec.args="{host} {port} {scheduler}"
```