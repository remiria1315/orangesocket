export type RGB = [number, number, number];
type ColorList = Record<string, RGB>;
const colors: ColorList = {
  "0": [0, 0, 0],
  "1": [0, 0, 0.667],
  "2": [0, 0.667, 0],
  "3": [0, 0.667, 0.667],
  "4": [0.667, 0, 0],
  "5": [0.667, 0, 0.667],
  "6": [1, 0.667, 0],
  "7": [0.773, 0.773, 0.773],
  "8": [0.333, 0.333, 0.333],
  "9": [0.267, 0.498, 1],
  "a": [0.333, 1, 0.333],
  "b": [0.333, 1, 1],
  "c": [1, 0.333, 0.333],
  "d": [1, 0.333, 1],
  "e": [1, 1, 0.333],
  "f": [1, 1, 1],
  "g": [0.937, 0.808, 0.086],
  "h": [0.851, 0.8, 0.722],
  "i": [0.663, 0.706, 0.718],
  "j": [0.561, 0.447, 0.49],
  "m": [0.933, 0.133, 0.173],
  "n": [0.784, 0.451, 0.388],
  "p": [1, 0.749, 0.118],
  "q": [0.075, 0.627, 0.271],
  "s": [0.373, 0.925, 1],
  "t": [0.341, 0.482, 1],
  "u": [0.714, 0.424, 0.867],
  "v": [1, 0.416, 0],
  "w": [0.545, 0.702, 1]
}

export function nearestColor(input: RGB): string {
    let nearest = "";
    let minDistance = Infinity;

    for (const [key, rgb] of Object.entries(colors)) {
        const distance =
            (input[0] - rgb[0]) ** 2 +
            (input[1] - rgb[1]) ** 2 +
            (input[2] - rgb[2]) ** 2;

        if (distance < minDistance) {
            minDistance = distance;
            nearest = key;
        }
    }

    return nearest;
}
export function parseHex(input: string): RGB {
    input = input.replace(/^#/, "");

    if (input.length === 3) {
        return input.split("").map(
            hex => parseInt(hex + hex, 16) / 255
        ) as RGB;
    }

    if (input.length === 6) {
        return [
            parseInt(input.slice(0, 2), 16) / 255,
            parseInt(input.slice(2, 4), 16) / 255,
            parseInt(input.slice(4, 6), 16) / 255
        ];
    }

    throw new Error("Invalid HEX color: " + input);
}