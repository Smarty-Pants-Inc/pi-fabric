// Newer hosts also pass keybinding hints to message renderers.
export const messageRenderOptions = (expanded: boolean, outputPad = 1) => ({
  expanded,
  outputPad,
  keyText: () => "",
  keyHint: (_key: string, description: string) => description,
});
