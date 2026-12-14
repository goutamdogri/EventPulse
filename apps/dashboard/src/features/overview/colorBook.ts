// Colour follows the type, never its rank (plan step 4). Eight pen inks, validated as a categorical set on the sheet
// (#fbfdfc): adjacent CVD ΔE >= 10.0, normal-vision ΔE >= 16.7, every ink >= 3:1. Red is not among them: it is the
// alarm colour. `__total__` and `__other__` are neutrals, not slots.

export const PALETTE = [
  '#2f62d6', // blue
  '#e5702e', // orange
  '#0b9a87', // teal
  '#b98400', // ochre
  '#d9579a', // rose
  '#2c8a2c', // leaf
  '#6c4fd8', // violet
  '#0e86b8', // cyan
] as const;

export const TOTAL_COLOR = '#18181b'; // ink: the whole pipeline (ember stays for the interface, not a series)
export const OTHER_COLOR = '#6f6f78'; // graphite
/** a 9th type at once (should not happen with top 8): neutral, never a generated hue */
export const OVERFLOW_COLOR = '#93a5a2';

/**
 * Hands out the palette's slots in fixed order and keeps them: a type keeps its slot while it is present, gets it
 * back when it returns if nobody took it meanwhile, and a newcomer takes the lowest free slot.
 */
export class ColorBook {
  private readonly slotOf = new Map<string, number>();
  private readonly ownerOf: (string | undefined)[] = [];

  assign(types: readonly string[]): ReadonlyMap<string, string> {
    const used = new Set<number>();
    for (const t of types) {
      const slot = this.slotOf.get(t);
      if (slot !== undefined) used.add(slot);
    }
    const out = new Map<string, string>();
    for (const t of types) {
      let slot = this.slotOf.get(t);
      if (slot === undefined) {
        slot = PALETTE.findIndex((_, i) => !used.has(i));
        if (slot < 0) {
          out.set(t, OVERFLOW_COLOR);
          continue;
        }
        const previous = this.ownerOf[slot];
        if (previous !== undefined) this.slotOf.delete(previous);
        this.ownerOf[slot] = t;
        this.slotOf.set(t, slot);
        used.add(slot);
      }
      out.set(t, PALETTE[slot]!);
    }
    return out;
  }
}
