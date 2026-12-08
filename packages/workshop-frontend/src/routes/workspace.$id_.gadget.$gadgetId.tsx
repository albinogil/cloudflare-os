import { createFileRoute } from '@tanstack/react-router'
import GadgetEditor from '../GadgetEditor'

/**
 * A link to one gadget: the editor's use-only view of that gadget alone, whatever the visitor's
 * access to the rest of the workspace (see GadgetEditor's `linkedGadgetId`). The gadget share
 * dialog hands these out; /workspace/$id?w= opens the whole workspace on a gadget.
 */
export const Route = createFileRoute('/workspace/$id_/gadget/$gadgetId')({
  component: GadgetEditor,
})
