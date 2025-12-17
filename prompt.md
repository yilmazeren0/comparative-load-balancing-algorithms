Act as a Senior Cloud Architect and Python Developer.

I need a complete implementation guide, code structure, and architectural explanation for a university capstone project titled: "Comparative Analysis of Load Balancing Algorithms in Cloud Environments with Simulated Implementation."

Project Goal: To simulate an end-to-end IoT cloud backend pipeline without physical hardware, focusing on performance comparison of load balancing algorithms under high traffic.

Required Tech Stack:

Language: Python

Middleware: Apache Kafka (to buffer incoming IoT data streams and decouple the generator from servers).

Infrastructure: Docker & Docker Compose (to simulate a pool of "Virtual Servers" with resource limits).

Visualization: Streamlit (for a real-time dashboard showing metrics).

System Architecture to Implement:

Request Generator (Mock IoT Devices): A Python script that generates synthetic data. It must support dynamic traffic patterns (e.g., normal load, sudden burst traffic, idle times) to stress test the system.

Message Queue (Kafka): The generator pushes data here. This acts as the buffer.

Load Balancer (The Core): A Python controller that consumes messages from Kafka and distributes them to Worker Nodes based on the selected algorithm.

Algorithms to implement: Round Robin, Weighted Round Robin, and Least Connections.

Worker Nodes (Docker Containers): Python-based containers that simulate processing a task (e.g., sleeping for random small intervals). They should have defined CPU/RAM limits to simulate stress.

Analytics Dashboard: A Streamlit app that visualizes real-time metrics.

Deliverables Required:

Project Structure: Folder hierarchy.

docker-compose.yml: To spin up Kafka, Zookeeper, and multiple Worker Node containers.

Python Scripts:

generator.py (with burst mode logic).

load_balancer.py (implementing the logic for the 3 algorithms).

worker.py (flask or simple script for the containers).

dashboard.py (Streamlit code).

Evaluation Metrics Logic: How to calculate and log Average Response Time (Latency), Throughput (Requests/sec), Error Rate (Dropped requests), and Resource Utilization.

Context for "Practical Implementation": Since this is a simulation, please explain how this architecture satisfies the "End-to-End IoT Pipeline" requirement (Sensing -> Connectivity -> Processing). Also, highlight how the Weighted Round Robin algorithm handles containers with different resource capacities in this Docker setup.

We should show every scenarios to show how differ algorithms. u can use 4 algorithm like round robin weighted round robin and choose another 2.   S  unum sırasında canlı demo yaparken parametreleri (sunucu sayısı veya gelen istek hızı) değiştirebiliyor musunuz? 