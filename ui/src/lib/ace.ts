import ace from 'ace-builds'
// Cloudscape's CodeEditor turns on basic autocompletion and snippets, which
// makes ace lazily inject ext-language_tools.js from its basePath. Bundling the
// extension registers it up front, so ace never injects the script tag that the
// SPA would answer with index.html.
import 'ace-builds/src-noconflict/ext-language_tools'

/**
 * Configure ace for a single-bundle SPA served under /ui/.
 *
 * ace infers its basePath from the <script> tag that loaded it. In a Vite
 * bundle there is none, so every dynamic load (the mode worker, an
 * unregistered mode or theme) resolves against the current route instead —
 * /ui/aws/cloudwatch/worker-json.js — and the SPA answers it with index.html.
 * The worker then dies with "Unexpected token '<'" and logs a console error on
 * any page that renders an editor.
 *
 * Every mode and theme the consoles use is imported explicitly, so only the
 * worker is dynamic, and no console editor needs one (the GCP editor lints JSON
 * inline on the main thread). Cloudscape's CodeEditor builds its own editor
 * through ace.edit, so the worker has to be turned off here rather than by each
 * caller: pin a base path for anything else ace asks for, then disable the
 * session worker on every editor this app creates.
 */
ace.config.set('basePath', '/ui/')

const edit = ace.edit.bind(ace)
ace.edit = ((el: never, options?: never) => {
  const editor = edit(el, options)
  editor.session.setUseWorker(false)
  return editor
}) as typeof ace.edit

export { ace }
