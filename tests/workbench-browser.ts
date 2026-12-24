import type { Server } from 'node:http';
import type { TestContext } from 'node:test';
import type { Browser } from 'playwright-core';

type Resources = { server?: Server; browser?: Pick<Browser, 'close'> };

// Node runs after hooks in registration order. Keep the fixture alive until
// Chrome stops polling and the host has released speculative TCP connections.
export function workbenchBrowser(t: TestContext, closeFixture?: () => Promise<void>) {
  const resources: Resources = {};
  t.after(async () => {
    try {
      await closeBrowserHost(resources);
    } finally {
      await closeFixture?.();
    }
  });
  return resources;
}

export async function closeBrowserHost({ browser, server }: Resources) {
  try {
    await browser?.close();
  } finally {
    if (server?.listening) {
      await new Promise<void>((resolve, reject) => {
        server.close(error => error ? reject(error) : resolve());
        server.closeAllConnections();
      });
    }
  }
}
