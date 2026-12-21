import type { AppLanguage } from '../../i18n/languages'
import el from '../../i18n/catalogs/fires.el.json'
import en from '../../i18n/catalogs/fires.en.json'

export const messages = { el, en }
export function formatArea(areaHa: number, language: AppLanguage, digits = 0) {
  const value = language === 'el' ? areaHa * 10 : areaHa
  const amount = value.toLocaleString(language === 'el' ? 'el-GR' : 'en-GB', { maximumFractionDigits: digits })
  return amount + ' ' + messages[language].area
}
