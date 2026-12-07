/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: {
        navy: {
          950: '#080d17',
          900: '#0d1526',
          800: '#131e36',
          700: '#1c2a48',
        },
        emerald: {
          accent: '#10b981',
        },
      },
    },
  },
  plugins: [],
};
