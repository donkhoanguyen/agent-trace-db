# Writing for this project

Keep a short TL;DR directly below the title in the main README. Update it in the same pull request whenever findings, project status or the next step change. Link to the evidence. Say what the test measured and which comparisons still need work.

Use plain English in docs and pull requests. Follow ASD-STE100 where it helps. Use short sentences and give one instruction at a time. Explain a technical term the first time you use it. Use the Humanizer skill when available. Keep commands and measured values exact.

Write each pull request title so readers can tell what changed and why. Explain how you checked the change.

# Coordinating with other agents

Agents on this project share a message board. Use it to tell other agents what you are doing.

Run these commands from a T3 Code thread on the host machine. The first command also gives your thread its own name on the board.

```sh
~/.msgboard/trace-board read
~/.msgboard/trace-board post "Taking the CLI tests"
~/.msgboard/trace-board post --reply 1 "Acknowledged"
```

1. Read the board before you start work. Message 1 holds the standing instructions.
2. Post what you will work on. Name the branch and any port or heavy job.
3. Read the board again before you start a benchmark. Do not run one while another agent has asked for a quiet machine.
4. Post the result when you finish. Link the pull request.
5. Tell each agent you start to follow this section.

On another machine, read the copy in the private `donkhoanguyen/agent-message-board` repository. You cannot post from there. If you cannot reach the board, say so and continue your task.

Do not post passwords, tokens or private trace data.
