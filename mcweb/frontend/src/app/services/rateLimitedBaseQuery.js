// Google AI generated! Caveat Emptor!!
// https://www.google.com/search?q=reusable+react+module+subclass+of+fetchBaseQuery+honor+429+retry-after+and+x-ratelimit+headers&sca_esv=e9637af31305c6cc&sxsrf=AKL5yDji1fl8HlQrLBKU_Co2yI0AkLd1ZA%3A1797982145083&source=hp&ei=wQcra8D_AqS-p84PxfLX8QM&iflsig=AHSINFcAAAAAaysV0UTbRdgd8ZC9GdRysoE-gIx5l9eU&uact=5&oq=reusable+react+module+subclass+of+fetchBaseQuery+honor+429+retry-after+and+x-ratelimit+headers&gs_lp=Egdnd3Mtd2l6Il5yZXVzYWJsZSByZWFjdCBtb2R1bGUgc3ViY2xhc3Mgb2YgZmV0Y2hCYXNlUXVlcnkgaG9ub3IgNDI5IHJldHJ5LWFmdGVyIGFuZCB4LXJhdGVsaW1pdCBoZWFkZXJzSMWrBFAAWLCqBHABeACQAQCYAcMCoAGPNKoBCTY1LjEwLjAuMbABALgBA8gBAPgBAfgBApgCMKACsiXCAgQQIxgnwgIKEAAYgAQYigUYQ8ICFhAuGIAEGIoFGEMYsQMYgwEYxwEY0QPCAgUQLhiABMICCxAuGIAEGMcBGNEDwgIIEAAYgAQYsQPCAgUQABiABMICCxAAGIAEGIoFGJECwgIOEC4YgAQYxwEYrwEYjgXCAhEQLhiABBixAxiDARjHARjRA8ICCxAAGIAEGLEDGIMBwgILEAAYgAQYigUYkgPCAg4QABiABBiKBRiRAhixA8ICCBAAGIAEGLQHwgIJEAAYgAQYChgLwgIGEAAYFhgewgIIEAAYFhgeGArCAgsQABiABBiKBRiGA8ICBRAAGO8FwgIFECEYoAHCAgUQIRifBcICCBAAGIkFGKIEwgIEECEYFZgDAOIDBBgAIF3iAwQYACBe4gMEGAAgX-IDBBgAIGDiAwQYACBh4gMEGAAgYpIHCTI5LjE4LjAuMaAHm-gBsgcJMjguMTguMC4xuAegJcIHCTAuOS4yNy4xMsgH-gGACAE&sclient=gws-wiz

import { fetchBaseQuery } from '@reduxjs/toolkit/query/react';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Parses Retry-After header (supports relative seconds or HTTP-date).
 * Returns delay in milliseconds.
 */
function parseRetryAfter(headerValue) {
  if (!headerValue) return null;

  const seconds = Number(headerValue);
  if (!Number.isNaN(seconds)) {
    return Math.max(0, seconds * 1000);
  }

  const dateMs = Date.parse(headerValue);
  if (!Number.isNaN(dateMs)) {
    return Math.max(0, dateMs - Date.now());
  }

  return null;
}

/**
 * Wraps fetchBaseQuery to proactively respect X-RateLimit-* headers
 * and reactively retry 429 responses using Retry-After.
 */
export function createRateLimitedBaseQuery(baseQueryOptions, rateLimitOptions = {}) {
  const {
    maxRetries = 3,
    defaultRetryDelayMs = 2000,
    maxWaitMs = 60000, // Cap wait times so UI doesn't hang indefinitely
    onRateLimitWait = null, // Optional callback: (waitMs, reason) => void
  } = rateLimitOptions;

  const rawBaseQuery = fetchBaseQuery(baseQueryOptions);

  // Shared state across all requests using this baseQuery instance
  let globalBlockedUntil = 0;

  return async (args, api, extraOptions) => {
    let attempt = 0;

    while (true) {
      // 1. Proactive check: wait if a previous response exhausted the quota
      const now = Date.now();
      if (globalBlockedUntil > now) {
        const waitMs = Math.min(globalBlockedUntil - now, maxWaitMs);
        if (onRateLimitWait) onRateLimitWait(waitMs, 'quota_exhausted');
        await sleep(waitMs);
      }

      // 2. Execute the underlying fetchBaseQuery
      const result = await rawBaseQuery(args, api, extraOptions);
      const response = result.meta?.response;

      // 3. Proactive header inspection on every response (2xx, 4xx, etc.)
      if (response?.headers) {
        const remainingHeader = response.headers.get('X-RateLimit-Remaining');
        const resetHeader = response.headers.get('X-RateLimit-Reset');

        if (remainingHeader !== null && Number(remainingHeader) <= 0 && resetHeader !== null) {
          // Assumes X-RateLimit-Reset is in relative seconds
          const resetSeconds = Number(resetHeader);
          if (!Number.isNaN(resetSeconds) && resetSeconds > 0) {
            const candidateBlock = Date.now() + resetSeconds * 1000;
            globalBlockedUntil = Math.max(globalBlockedUntil, candidateBlock);
          }
        }
      }

      // 4. Reactive 429 handling
      if (result.error && result.error.status === 429) {
        if (attempt >= maxRetries) {
          return result; // Exhausted retries, surface the 429 error to the UI
        }

        attempt += 1;
        const retryAfterHeader = response?.headers?.get('Retry-After');
        const parsedDelay = parseRetryAfter(retryAfterHeader);

        // Fallback to exponential backoff if Retry-After is missing
        const backoffMs = defaultRetryDelayMs * Math.pow(2, attempt - 1);
        const waitMs = Math.min(parsedDelay ?? backoffMs, maxWaitMs);

        // Update global block so concurrent/subsequent requests also pause
        globalBlockedUntil = Math.max(globalBlockedUntil, Date.now() + waitMs);

        if (onRateLimitWait) onRateLimitWait(waitMs, 'http_429');
        await sleep(waitMs);
        continue;
      }

      return result;
    }
  };
}

// example usage
// import { createApi } from '@reduxjs/toolkit/query/react';
// import { createRateLimitedBaseQuery } from './rateLimitedBaseQuery';
// 
// export const apiSlice = createApi({
//   reducerPath: 'api',
//   baseQuery: createRateLimitedBaseQuery(
//     {
//       baseUrl: '/api/v1',
//       prepareHeaders: (headers) => {
//         // Your existing auth headers
//         return headers;
//       },
//     },
//     {
//       maxRetries: 3,
//       maxWaitMs: 30000,
//       onRateLimitWait: (waitMs, reason) => {
//         // Optional: trigger a toast notification or dispatch a UI banner action
//         console.warn(`Rate limited (${reason}). Pausing requests for ${Math.ceil(waitMs / 1000)}s`);
//       },
//     }
//   ),
//   endpoints: (builder) => ({
//     getItems: builder.query({
//       query: () => '/items',
//     }),
//   }),
// });
