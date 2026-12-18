# Owner correction: development checkout

The owner reaffirmed that CMMS development belongs in memory-server-dev and
explicitly authorized copying this task there, committing and pushing it.
The deployment checkout was mistakenly used for initial authoring. Its files
were preserved; four scoped source files plus this task card were copied to
the development checkout at the same base revision. Unrelated existing research
artifacts are excluded. README now documents checkout separation. The portable
skill and examples are byte-identical to the already approved version.
Security checks remain excluded under the owner's task instruction.

Verified: source distribution, wheel, asset byte identity, eight schema-valid
example payloads and documented installation rehearsal all pass from the
development candidate. DeepSeek delta verdict is APPROVE with no findings.
The operator instruction is updated in README, CMMS durable guidance and the
approved memory-observation-pipeline skill patch 74419cb3.
