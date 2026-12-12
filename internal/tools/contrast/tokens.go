package main

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// Theme names one of the two palettes a token carries.
type Theme string

const (
	Light Theme = "light"
	Dark  Theme = "dark"
)

// Themes is both palettes, in the order a report prints them.
var Themes = []Theme{Light, Dark}

// Color is a colour with its channels in 0..255 and its alpha in 0..1. A
// token with alpha is composited over its background before it is measured.
type Color struct {
	Red, Green, Blue float64
	Alpha            float64
}

// Palette holds one theme's resolved colours by token name, without the
// leading "--".
type Palette map[string]Color

// tokenLine matches `--name: value;` inside the token file. Values run to the
// semicolon, so a light-dark() pair with its own commas stays whole.
var tokenLine = regexp.MustCompile(`(?m)^\s*--([a-z0-9-]+)\s*:\s*([^;]+);`)

// lightDarkCall matches `light-dark(<light>, <dark>)` at the top level of a
// value. The two arguments never nest another light-dark(), so splitting on
// the comma that sits outside any parentheses is enough.
var lightDarkCall = regexp.MustCompile(`^light-dark\((.*)\)$`)

// varRef matches `var(--other)`, with or without a fallback.
var varRef = regexp.MustCompile(`^var\(\s*--([a-z0-9-]+)\s*(?:,[^)]*)?\)$`)

// LoadPalettes reads the token stylesheet and resolves every colour token
// into the light palette and the dark palette. A token whose value is not a
// colour (a size, a shadow, a font stack) is skipped; a token that points at
// another token with var() follows it.
func LoadPalettes(path string) (map[Theme]Palette, error) {
	source, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	raw := map[string]string{}
	order := []string{}
	for _, match := range tokenLine.FindAllStringSubmatch(stripComments(string(source)), -1) {
		name, value := match[1], strings.TrimSpace(match[2])
		if _, seen := raw[name]; !seen {
			order = append(order, name)
		}
		raw[name] = value
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("%s declares no tokens", path)
	}

	palettes := map[Theme]Palette{Light: Palette{}, Dark: Palette{}}
	for _, theme := range Themes {
		for _, name := range order {
			resolved, isColor := resolve(raw, name, theme, 0)
			if isColor {
				palettes[theme][name] = resolved
			}
		}
	}
	return palettes, nil
}

// resolve turns one token's declared value into a colour for one theme. It
// follows a var() chain, picks the matching side of a light-dark() pair, and
// reports false for a value that is not a colour.
func resolve(raw map[string]string, name string, theme Theme, depth int) (Color, bool) {
	if depth > 8 {
		return Color{}, false
	}
	value, ok := raw[name]
	if !ok {
		return Color{}, false
	}
	if ref := varRef.FindStringSubmatch(value); ref != nil {
		return resolve(raw, ref[1], theme, depth+1)
	}
	if pair := lightDarkCall.FindStringSubmatch(value); pair != nil {
		light, dark, split := splitPair(pair[1])
		if !split {
			return Color{}, false
		}
		if theme == Light {
			return ParseColor(light)
		}
		return ParseColor(dark)
	}
	return ParseColor(value)
}

// splitPair cuts light-dark()'s two arguments apart at the comma that sits
// outside every nested call, so rgba(16, 24, 40, .1) survives it.
func splitPair(args string) (string, string, bool) {
	depth := 0
	for index, char := range args {
		switch char {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				return strings.TrimSpace(args[:index]), strings.TrimSpace(args[index+1:]), true
			}
		}
	}
	return "", "", false
}

var hexColor = regexp.MustCompile(`^#([0-9a-fA-F]{3}|[0-9a-fA-F]{6})$`)
var rgbColor = regexp.MustCompile(`^rgba?\(([^)]*)\)$`)

// ParseColor reads the colour notations the token file uses: #rgb, #rrggbb,
// rgb() and rgba().
func ParseColor(text string) (Color, bool) {
	text = strings.TrimSpace(text)
	if hex := hexColor.FindStringSubmatch(text); hex != nil {
		digits := hex[1]
		if len(digits) == 3 {
			digits = string([]byte{digits[0], digits[0], digits[1], digits[1], digits[2], digits[2]})
		}
		value, err := strconv.ParseUint(digits, 16, 32)
		if err != nil {
			return Color{}, false
		}
		return Color{
			Red:   float64((value >> 16) & 0xff),
			Green: float64((value >> 8) & 0xff),
			Blue:  float64(value & 0xff),
			Alpha: 1,
		}, true
	}
	if parts := rgbColor.FindStringSubmatch(text); parts != nil {
		fields := strings.FieldsFunc(parts[1], func(char rune) bool { return char == ',' || char == '/' })
		if len(fields) < 3 {
			return Color{}, false
		}
		numbers := make([]float64, 0, 4)
		for _, field := range fields {
			number, err := strconv.ParseFloat(strings.TrimSpace(field), 64)
			if err != nil {
				return Color{}, false
			}
			numbers = append(numbers, number)
		}
		color := Color{Red: numbers[0], Green: numbers[1], Blue: numbers[2], Alpha: 1}
		if len(numbers) > 3 {
			color.Alpha = numbers[3]
		}
		return color, true
	}
	return Color{}, false
}

// stripComments removes /* … */ so a colour mentioned in prose is never read
// as a declaration.
func stripComments(source string) string {
	var out strings.Builder
	for {
		start := strings.Index(source, "/*")
		if start < 0 {
			out.WriteString(source)
			return out.String()
		}
		out.WriteString(source[:start])
		end := strings.Index(source[start:], "*/")
		if end < 0 {
			return out.String()
		}
		source = source[start+end+2:]
	}
}

// Over composites a colour with alpha onto an opaque background, which is
// what the eye sees and so what the ratio must be measured against.
func (color Color) Over(background Color) Color {
	if color.Alpha >= 1 {
		return color
	}
	blend := func(front, back float64) float64 { return front*color.Alpha + back*(1-color.Alpha) }
	return Color{
		Red:   blend(color.Red, background.Red),
		Green: blend(color.Green, background.Green),
		Blue:  blend(color.Blue, background.Blue),
		Alpha: 1,
	}
}

// Hex prints the colour the way the token file writes it.
func (color Color) Hex() string {
	round := func(channel float64) int { return int(channel + 0.5) }
	return fmt.Sprintf("#%02x%02x%02x", round(color.Red), round(color.Green), round(color.Blue))
}

// Luminance is WCAG 2.1 relative luminance.
func (color Color) Luminance() float64 {
	channel := func(raw float64) float64 {
		scaled := raw / 255
		if scaled <= 0.03928 {
			return scaled / 12.92
		}
		return math.Pow((scaled+0.055)/1.055, 2.4)
	}
	return 0.2126*channel(color.Red) + 0.7152*channel(color.Green) + 0.0722*channel(color.Blue)
}

// ContrastRatio is the WCAG 2.1 ratio between two opaque colours, from 1 to 21.
func ContrastRatio(foreground, background Color) float64 {
	first, second := foreground.Luminance(), background.Luminance()
	if first < second {
		first, second = second, first
	}
	return (first + 0.05) / (second + 0.05)
}
