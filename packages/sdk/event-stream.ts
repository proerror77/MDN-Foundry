/** Read SSE data events across arbitrary UTF-8 byte, CR/LF and network chunk boundaries. */
export async function* sseData(response: Response, maxBytes: number) {
  const mediaType = response.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase();
  if (!response.ok || !response.body || mediaType !== 'text/event-stream')
    throw new Error('Expected an event stream');
  const reader = response.body.getReader(), decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
  let pending = '', bytes = 0, skipLF = false, atStart = true;
  let data: string[] = [];
  try {
    while (true) {
      const part = await reader.read();
      if (part.done) { pending += decoder.decode(); break; }
      bytes += part.value.byteLength;
      if (bytes > maxBytes) throw new Error('Event stream exceeded its byte limit');
      const decoded = decoder.decode(part.value, { stream: true });
      if (!decoded) continue;
      let start = 0;
      if (atStart) {
        atStart = false;
        if (decoded[0] === '\uFEFF') start = 1;
      } else if (skipLF && decoded[0] === '\n') {
        start = 1;
      }
      skipLF = false;
      for (let i = start; i < decoded.length; i++) {
        const character = decoded[i];
        if (character !== '\r' && character !== '\n') continue;
        const line = pending + decoded.slice(start, i);
        pending = '';
        if (character === '\r') {
          if (decoded[i+1] === '\n') i++;
          else if (i+1 === decoded.length) skipLF = true;
        }
        start = i+1;
        if (!line) {
          if (data.length) yield data.join('\n');
          data = [];
        } else if (line.startsWith('data:')) data.push(line.slice(5).replace(/^ /, ''));
        else if (line === 'data') data.push('');
      }
      pending += decoded.slice(start);
    }
    if (pending || data.length) throw new Error('Incomplete stream event');
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
