Notes

Team: Dias Batyrkair (solo)

How to run my image: <img width="1458" height="828" alt="image" src="https://github.com/user-attachments/assets/8dda581f-c7f1-4e43-bcc3-42831ebbb6b5" />


In a clone of this repository: docker pull ghcr.io/kamp993/cdc-lab2:$(git rev-parse HEAD), then IMAGE=ghcr.io/kamp993/cdc-lab2:$(git rev-parse HEAD) docker compose up. The nodes listen on localhost ports 8001, 8002 and 8003.

One design decision and why:

Each node keeps one numbered queue for every peer and sends it in order until the peer confirms it. The receiver ignores numbers it has already processed. This gives FIFO, exactly-once links in one place: chat and the store need no separate retry or duplicate logic, and Chandy-Lamport requires FIFO links. The cost is that an unreachable peer's queue grows in memory.

One bug I had, how I found it, and a link to the commit that fixed it:

TODO
