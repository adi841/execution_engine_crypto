# PROJECT ALPHA
Is responsible for execution across multiple clients

### 1. `main`
This branch is dedicated to the development of the core execution system. Here, we focus on implementing and improving the algorithms and logic that power the execution part of the system.
- **Main Scripts:**
  - `main.py`: [Runs execution logic, fetches trades from DB and interacts with `ZMQ_SERVER.py` to send trades to CoinRoutes]
  - `ZMQ_SERVER.py`: [Connects to clients session and manages stall Pft Take orders (To save order limit on CR)]
# shared_utils
