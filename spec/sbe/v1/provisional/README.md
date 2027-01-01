# Provisional quote vectors

Use these as proposed test inputs for P01, P02, P04 and P07. They are raw data files to import into a dedicated test tree. They carry no external execution requirement. The XML is well-formed. The upstream XSD, reference generator and actual VOLTS manifest compiler still need to validate the pair. Replace example IDs only in a deliberate versioned revision of all dependent fixtures.

- [quote.yaml](quote.yaml) describes the logical memory topic. For a separate durable run explicitly compile mode journaled into a new bundle with its own identity.
- [quote.xml](quote.xml) defines a little-endian 8-byte header and a 32-byte fixed block. [binding.json](binding.json) specifies additional domain restrictions and the six-place price mapping. It is input to a future compiler, not an installed CLI format.
- [vectors.json](vectors.json) contains hexadecimal bytes, expected layer and verdict for valid and invalid examples. [quote.sbe](quote.sbe) is the naked application message. [publish.bin](publish.bin) and [upsert.bin](upsert.bin) include the proposed VOLTS envelope. None includes WebSocket header or masking.
- [trace.json](trace.json) is a hand-defined logical history with conditional and duplicate outcomes. Use this as a starting oracle independent of the production encoder.

The valid record uses AAPL, prices 100.250000 and 100.270000, and timestamp 9007199254740993, deliberately above the exact integer range of Number in JavaScript. The native symbol is AAPL plus four zero bytes. For the conditional producer example, use an equivalent journaled binding on a separate strict session, with the producer sequence and expected version seeded. Each example is independent. A mock session has write/read topic handle 7 and subscription handle 9, epoch 1 with next delivery sequence 2 and prior version 10. The example event at offset 11 uses correlation 42 on ingress. The negative envelope cases are defensive boundary checks. Rejection can happen earlier at a lower layer where indicated.

The generator used for this plan calculated offsets and re-read the sample bytes locally. Independent codec confirmation is a mandatory implementation task.
