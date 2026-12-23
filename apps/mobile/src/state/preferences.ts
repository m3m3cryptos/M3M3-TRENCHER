/** Pure helpers of the display preferences (persisted as "1" / "0"). */
export function parseBoolPref(raw: string | null | undefined, fallback: boolean): boolean {
  if (raw === '1') return true;
  if (raw === '0') return false;
  return fallback;
}

export function serializeBoolPref(value: boolean): string {
  return value ? '1' : '0';
}
