import readline from 'node:readline';
import { decode, encode, topic } from './topic.js';
if (topic.name !== 'desk.orders' || topic.version !== '1.0.0') throw new Error('binding');
for await (const line of readline.createInterface({ input: process.stdin })) {
  try {
    console.log(encode(decode(JSON.parse(line), 'A')));
  } catch (error) {
    if (!(error instanceof TypeError)) throw error;
    console.log('null');
  }
}
