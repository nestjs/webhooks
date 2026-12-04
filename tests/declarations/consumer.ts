import type { WebhookVerifier, WebhooksModuleRootOptions, WebhooksModuleStructure } from '@nestjs/webhooks';

// Compile-time checks against the built declarations in `dist`, as a consumer
// sees them. Verified by `tsc -p tests/declarations` after `npm run build`.

// What `forRoot()` takes can be named by an app.
export type Named = [WebhooksModuleRootOptions, WebhooksModuleStructure];

// What the package marks as internal is not in its declarations.
export function internals(verifier: WebhookVerifier) {
  // @ts-expect-error internal
  verifier.receiverConfig('stripe');
  // @ts-expect-error internal
  verifier.requireInbox();
  verifier.verify;
}
