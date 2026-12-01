# AI Tool Usage

## Tools I Used

- **Claude (chat)** for the design phase: going through the assignment, discussing the architecture, comparing options, and writing the implementation plan.
- **Claude Code (VS Code)** for the implementation: building the code task by task from my plan, writing the tests, running the stack and the demos, and drafting the docs. I reviewed each checkpoint, pushed back on decisions, and made the final calls.

## What Helped Most

**Simulations of the system.** Before writing any code, I asked Claude to build interactive simulations of a job going through the pipeline. The last version showed the database tables changing at every step, including a worker crashing in the middle and the reaper picking the job up again. Seeing the rows change (status, attempt, heartbeat, which files exist on disk) made it much easier to check that the design actually held together, and to spot gaps, like what happens to a half-written file after a crash.

**A detailed plan before implementation.** Once the main decisions were made, I had Claude turn them into a written plan, with a checklist mapped to every requirement in the assignment. Building from that plan kept the work aligned with the requirements and made it easy to see what was done and what was missing.

## What I Had to Fix

**Auto-adding a `validate` step.** Claude suggested that if a client sends a pipeline without `validate`, the system should add one automatically at the start. It also described the step order as something "explicitly defined" in the assignment. When I asked if it was sure, it went back to the document and admitted the assignment doesn't say that, and that it had presented its own reading as a fact. We dropped the auto-validate idea: the system runs exactly the steps the client sends, and an incompatible chain is rejected before the job is created. I wrote the step order rule down as an assumption instead.

**The reaper also deleting files.** In the first design, one process both recovered stuck jobs and deleted expired files. Claude combined them for convenience. I pushed back, because these are two different jobs: recovery should be fast and only change status, while cleanup is slower and is the only thing that deletes data. We split them into a `reaper` and a `cleaner`, and only the cleaner is allowed to delete files.

**The upload size limit.** Claude added an early `Content-Length` check to the upload endpoint and documented it as refusing oversized uploads "before any bytes are read". When I reviewed `DECISIONS.md`, it turned out that FastAPI parses the whole multipart body, and writes the file to a temp file, before the handler runs, so the check can never stop a transfer. The claim was removed from the docs, and the real fix (a streaming multipart parser, or a limit at the reverse proxy) became section 5 of `DECISIONS.md`.

## What AI Struggled With

**Staying exact about the assignment.** Several times it filled gaps in the instructions with its own assumptions and stated them as if they were requirements. I had to keep going back to the PDF to check what was actually written.

**Claims that weren't checked.** Some statements, like "everything here was tested", were not something it had verified. I had to run things and check for myself instead of taking those claims as given.
