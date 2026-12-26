// Syntax colours for the docs, drawn from the landing page's amber and warm browns.
const theme = (name, type, c) => ({
  name,
  type,
  colors: { 'editor.background': c.bg, 'editor.foreground': c.ink },
  tokenColors: [
    { settings: { foreground: c.ink, background: c.bg } },
    { scope: ['comment', 'punctuation.definition.comment'], settings: { foreground: c.comment } },
    { scope: ['keyword', 'storage', 'keyword.operator.word'], settings: { foreground: c.keyword, fontStyle: 'bold' } },
    { scope: ['keyword.operator', 'punctuation'], settings: { foreground: c.ink, fontStyle: '' } },
    { scope: ['string', 'punctuation.definition.string'], settings: { foreground: c.string } },
    { scope: ['constant', 'constant.numeric', 'variable', 'constant.character.escape'], settings: { foreground: c.number } },
    { scope: ['entity.name.function', 'support.function', 'entity.name.command'], settings: { foreground: c.name } },
  ],
});

export const codeThemes = [
  theme('flaro-dark', 'dark', {
    bg: '#1e140b', ink: '#f4ece4', comment: '#a5958a', keyword: '#f59e0b', string: '#c9cf95', number: '#ffb38a', name: '#ffdca3',
  }),
  theme('flaro-light', 'light', {
    bg: '#efe7dd', ink: '#1a1110', comment: '#6b5b53', keyword: '#a34100', string: '#4f5a12', number: '#8f2f1a', name: '#6b3a00',
  }),
];
