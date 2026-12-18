package worker

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/stretchr/testify/require"
)

// infUTF16 encodes text as UTF-16LE with a byte order mark, as Windows writes most driver INF files.
func infUTF16(text string) []byte {
	units := utf16.Encode([]rune(text))
	data := make([]byte, 0, 2+2*len(units))
	data = append(data, 0xff, 0xfe)
	for _, unit := range units {
		data = append(data, byte(unit), byte(unit>>8))
	}

	return data
}

// infLatin1 encodes text with one byte per character; every character must be below U+0100.
func infLatin1(text string) []byte {
	data := make([]byte, 0, len(text))
	for _, r := range text {
		data = append(data, byte(r))
	}

	return data
}

// infText builds a small INF file from its sections, in order, one "[name]" header and its lines each.
func infText(sections ...string) string {
	return strings.Join(sections, "\r\n") + "\r\n"
}

// Synthetic INF sections for the classification tests. They are written for these tests only.
const (
	infVersionVMware   = "[Version]\r\nSignature = \"$Windows NT$\"\r\nClass = Mouse\r\nProvider = %Maker%\r\nDriverVer = 01/02/2026,1.2.3.4"
	infVersionBroadcom = "[Version]\r\nSignature = \"$Windows NT$\"\r\nClass = System\r\nProvider = %Maker%"
	infMakerVMware     = "[Strings]\r\nMaker = \"VMware, Inc.\"\r\nThing = \"Test pointer device\""
	infMakerBroadcom   = "[Strings]\r\nMaker = \"Broadcom Inc.\"\r\nThing = \"Test bus device for VMware\""
	infManufacturer    = "[Manufacturer]\r\n%Maker% = TestModels, NTamd64, NTarm64"
)

func TestClassifyINF(t *testing.T) {
	pointer := infText(infVersionVMware, infManufacturer,
		"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003, *PNP0F13",
		"[TestInstall.Services]\r\nAddService = testsvc, 0x2, TestService",
		infMakerVMware)

	for _, tc := range []struct {
		name   string
		data   []byte
		want   vmINFOwner
		reason string
	}{
		{"VMware ACPI hardware ID, ASCII", []byte(pointer), vmINFOwned, ""},
		{"VMware ACPI hardware ID, UTF-16LE", infUTF16(pointer), vmINFOwned, ""},
		{"VMware ACPI hardware ID, UTF-8 BOM", append([]byte{0xef, 0xbb, 0xbf}, pointer...), vmINFOwned, ""},
		{"VMware ACPI hardware ID, Latin-1 value", infLatin1(pointer + "[Extra]\r\nNote = caf\u00e9\r\n"), vmINFOwned, ""},
		{"VMware PCI hardware ID with subsystem and revision", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, PCI\\VEN_15AD&DEV_0405&SUBSYS_040515AD&REV_00", infMakerVMware)), vmINFOwned, ""},
		{"VMware USB hardware ID with interface", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTarm64]\r\n%Thing% = TestInstall, USB\\VID_0E0F&PID_0003&MI_00", infMakerVMware)), vmINFOwned, ""},
		{"VMware star hardware ID in the undecorated section", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels]\r\n%Thing% = TestInstall, *VMW0003", infMakerVMware)), vmINFOwned, ""},
		{"VMware service only", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.NTamd64.Services]\r\nAddService = VMMouse, 0x2, TestService", infMakerVMware)), vmINFOwned, ""},
		{"VMware service through a string", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.Services]\r\nAddService = %Svc%, 0x2, TestService",
			infMakerVMware+"\r\nSvc = vmusbmouse")), vmINFOwned, ""},
		{"VMware service of DefaultInstall", []byte(infText(infVersionVMware,
			"[DefaultInstall.NTamd64.Services]\r\nAddService = vmmemctl, 0x2, TestService", infMakerVMware)), vmINFOwned, ""},
		{"VMware firmware", []byte(infText(strings.Replace(infVersionVMware, "Class = Mouse", "Class = Firmware", 1), infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, UEFI\\RES_{C9CF6ED5-7195-4824-B60B-7ACDC14B6C82}", infMakerVMware)), vmINFOwned, ""},
		{"Broadcom with a VMware hardware ID", []byte(infText(infVersionBroadcom, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, PCI\\VEN_15AD&DEV_0740", infMakerBroadcom)), vmINFOwned, ""},
		{"Literal quoted provider", []byte(infText(strings.Replace(infVersionVMware, "%Maker%", "\"VMware, Inc.\"", 1), infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware)), vmINFOwned, ""},
		{"Provider only in agreeing localized strings", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003",
			"[Strings.0409]\r\nMaker = \"VMware, Inc.\"\r\nThing = \"Device\"",
			"[Strings.0407]\r\nMaker = \"VMware, Inc.\"\r\nThing = \"Ger\u00e4t\"")), vmINFOwned, ""},
		{"Line continuation", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, \\\r\n    ACPI\\VMW0003", infMakerVMware)), vmINFOwned, ""},

		// Kept: no VMware driver identity, or another provider.
		{"Broadcom with only the word VMware", []byte(infText(infVersionBroadcom, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ROOT\\TESTBUS",
			"[TestInstall.Services]\r\nAddService = vmci, 0x2, TestService", infMakerBroadcom)), vmINFOther, "without VMware driver identity"},
		{"Broadcom firmware", []byte(infText(strings.Replace(infVersionBroadcom, "Class = System", "Class = Firmware", 1), infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, UEFI\\RES_{C9CF6ED5-7195-4824-B60B-7ACDC14B6C82}", infMakerBroadcom)), vmINFOther, "without VMware driver identity"},
		{"VMware generic mouse only", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.Services]\r\nAddService = i8042prt, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"VMware firmware ID without the firmware class", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, UEFI\\RES_{C9CF6ED5-7195-4824-B60B-7ACDC14B6C82}", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Bare VMW is no hardware ID", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMWARE, *VMW03, ROOT\\VMW0003", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Hardware ID with a suffix", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, PCI\\VEN_15AD&DEV_0405&CC_0300", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Hardware ID outside a model section", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[OtherModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Hardware ID in a comment", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13 ; ACPI\\VMW0003", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Hardware ID as the install section", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = ACPI\\VMW0003", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Service of an install section that no model names", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[OtherInstall.Services]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Service of an nt decoration that is not a platform", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.NTExtra.Services]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Service of a decorated install section with a version", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.NTamd64.10.0...16299.Services]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOwned, ""},
		{"Service of a decoration that is not a platform", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.Extra.Services]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Service outside a services section", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Microsoft with a VMware hardware ID", []byte(infText(strings.Replace(infVersionVMware, "%Maker%", "%MSFT%", 1), infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, PCI\\VEN_15AD&DEV_07B0",
			"[TestInstall.Services]\r\nAddService = vmxnet3ndis6, 0x2, TestService",
			"[Strings]\r\nMSFT = \"Microsoft\"\r\nMaker = \"VMware, Inc.\"\r\nThing = \"Test adapter\"")), vmINFOther, "provider Microsoft"},
		{"Provider of a lookalike", []byte(infText(strings.Replace(infVersionVMware, "%Maker%", "\"VMware, Inc. Test\"", 1), infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware)), vmINFOther, "provider VMware, Inc. Test"},

		// Indeterminate: never deleted.
		{"No provider", []byte(infText("[Version]\r\nClass = Mouse", infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware)), vmINFIndeterminate, "0 Provider entries"},
		{"Two providers", []byte(infText(infVersionVMware+"\r\nProvider = %Maker%", infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware)), vmINFIndeterminate, "2 Provider entries"},
		{"Undefined provider string", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", "[Strings]\r\nThing = \"Device\"")), vmINFIndeterminate, "Undefined string"},
		{"Duplicate provider string", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware+"\r\nMaker = \"Other\"")), vmINFIndeterminate, "Duplicate string"},
		{"Conflicting localized strings", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003",
			"[Strings.0409]\r\nMaker = \"VMware, Inc.\"", "[Strings.0407]\r\nMaker = \"Other\"")), vmINFIndeterminate, "Conflicting string"},
		{"Composite provider string", []byte(infText(strings.Replace(infVersionVMware, "%Maker%", "%Maker% Test", 1), infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware)), vmINFIndeterminate, "Unsupported string expansion"},
		{"Malformed section after a match", []byte(pointer + "[Broken\r\n"), vmINFIndeterminate, "Malformed section header"},
		{"Unbalanced quote after a match", []byte(pointer + "[Extra]\r\nKey = \"open\r\n"), vmINFIndeterminate, "Unbalanced quotes"},
		{"Dangling continuation", []byte(pointer + "[Extra]\r\nKey = value \\"), vmINFIndeterminate, "Dangling line continuation"},
		{"NUL byte", []byte(strings.Replace(pointer, "Mouse", "Mo\x00use", 1)), vmINFIndeterminate, "NUL character"},
		{"Odd UTF-16LE length", append(infUTF16(pointer), 'x'), vmINFIndeterminate, "Odd UTF-16LE length"},
		{"Lone UTF-16 surrogate", append(infUTF16(pointer), 0x00, 0xd8), vmINFIndeterminate, "Invalid UTF-16LE"},
		{"UTF-16BE", append([]byte{0xfe, 0xff}, 0x00, '['), vmINFIndeterminate, "UTF-16BE is not supported"},
		{"UTF-32LE", append([]byte{0xff, 0xfe, 0x00, 0x00}, '[', 0, 0, 0), vmINFIndeterminate, "UTF-32 is not supported"},
		{"Invalid UTF-8 after a BOM", append([]byte{0xef, 0xbb, 0xbf}, append([]byte(pointer), 0xff)...), vmINFIndeterminate, "Invalid UTF-8"},
		{"Too large", []byte(pointer + strings.Repeat(";\r\n", vmINFMaxBytes/3)), vmINFIndeterminate, "larger than the INF size limit"},
		{"Line too long", []byte(pointer + "[Extra]\r\nKey = " + strings.Repeat("x", vmINFMaxLine) + "\r\n"), vmINFIndeterminate, "Line too long"},
		{"Too many lines", []byte(pointer + "[Extra]\r\n" + strings.Repeat("K=v\r\n", vmINFMaxLines)), vmINFIndeterminate, "Too many lines"},
		{"Too many sections", []byte(pointer + infManySections()), vmINFIndeterminate, "Too many sections"},
		{"Repeated section headers", []byte(pointer + strings.Repeat("[Extra]\r\n", vmINFMaxSections)), vmINFIndeterminate, "Too many sections"},
		{"Oversized comment", []byte(pointer + ";" + strings.Repeat("x", vmINFMaxLine) + "\r\n"), vmINFIndeterminate, "Line too long"},
		{"Too many blank lines", []byte(pointer + strings.Repeat("\n", vmINFMaxLines)), vmINFIndeterminate, "Too many lines"},
		{"Continuation before the final line feed", []byte(pointer + "[Extra]\r\nKey = value \\\n"), vmINFIndeterminate, "Dangling line continuation"},
		{"Base and localized provider disagree", []byte(pointer + "[Strings.0409]\r\nMaker = \"Microsoft\"\r\n"), vmINFIndeterminate, "Conflicting string"},
		{"Two Class entries", []byte(infText(infVersionVMware+"\r\nClass = Firmware", infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, UEFI\\RES_{C9CF6ED5-7195-4824-B60B-7ACDC14B6C82}", infMakerVMware)), vmINFIndeterminate, "2 Class entries"},
		{"Empty base string with a localized provider", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003",
			"[Strings]\r\nMaker = \"\"\r\nThing = \"Device\"", "[Strings.0409]\r\nMaker = \"VMware, Inc.\"")), vmINFIndeterminate, "Undefined string"},
		{"Empty localized provider", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003",
			"[Strings.0409]\r\nMaker = \"VMware, Inc.\"", "[Strings.0407]\r\nMaker = \"\"")), vmINFIndeterminate, "Conflicting string"},
		{"Nested provider token", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003",
			"[Strings]\r\nMaker = \"%Other%\"\r\nOther = \"VMware, Inc.\"\r\nThing = \"Device\"")), vmINFIndeterminate, "Undefined string"},
		{"Blank section header", []byte(pointer + "[ ]\r\n"), vmINFIndeterminate, "Malformed section header"},
		{"Model line without an install section", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = , ACPI\\VMW0003", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Service of a version decoration that is no version", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.NTamd64.xxx.Services]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Manufacturer line without a key", []byte(infText(infVersionVMware, "[Manufacturer]\r\n= TestModels, NTamd64",
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, ACPI\\VMW0003", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Install name with a trailing dot", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall., *PNP0F13",
			"[TestInstall..Services]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Decorated install name with a trailing dot", []byte(infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall., *PNP0F13",
			"[TestInstall..NTamd64.Services]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
		{"Service without any install section", []byte(infText(infVersionVMware, "[Debug.Services]\r\nAddService = vmci, 0x2, TestService", infMakerVMware)), vmINFOther, "without VMware driver identity"},
	} {
		// A case in plain ASCII runs in all three encodings of a Windows INF file.
		variants := map[string][]byte{"as written": tc.data}
		if !slices.ContainsFunc(tc.data, func(b byte) bool { return b >= 0x80 }) {
			variants["in UTF-16LE"] = infUTF16(string(tc.data))
			variants["in UTF-8 with BOM"] = append([]byte{0xef, 0xbb, 0xbf}, tc.data...)
		}

		for encoding, data := range variants {
			t.Run(tc.name+" "+encoding, func(t *testing.T) {
				owner, _, reason := classifyINF(data)
				require.Equal(t, tc.want, owner, reason)
				require.Contains(t, reason, tc.reason)
			})
		}
	}
}

func TestClassifyINFASCIICase(t *testing.T) {
	// U+017F (long s) folds to "s" in Unicode case folding; INF names compare in ASCII case only, so a lookalike never
	// counts as a VMware service, keyword or hardware ID.
	long := string(rune(0x17f))
	for name, text := range map[string]string{
		"service name": infText(infVersionVMware, infManufacturer, "[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.Services]\r\nAddService = vmmou"+long+"e, 0x2, TestService", infMakerVMware),
		"AddService keyword": infText(infVersionVMware, infManufacturer, "[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.Services]\r\nAdd"+long+"ervice = vmmouse, 0x2, TestService", infMakerVMware),
		"services section": infText(infVersionVMware, infManufacturer, "[TestModels.NTamd64]\r\n%Thing% = TestInstall, *PNP0F13",
			"[TestInstall.Service"+long+"]\r\nAddService = vmmouse, 0x2, TestService", infMakerVMware),
		"Class keyword": infText(strings.Replace(infVersionVMware, "Class = Mouse", "Cla"+long+"s = Firmware", 1), infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, UEFI\\RES_{C9CF6ED5-7195-4824-B60B-7ACDC14B6C82}", infMakerVMware),
		"hardware ID": infText(infVersionVMware, infManufacturer,
			"[TestModels.NTamd64]\r\n%Thing% = TestInstall, U"+long+"B\\VID_0E0F&PID_0003", infMakerVMware),
	} {
		t.Run(name, func(t *testing.T) {
			owner, _, reason := classifyINF(infUTF16(text))
			require.Equal(t, vmINFOther, owner, reason)
		})
	}
}

// infManySections returns more distinct section headers than the parser accepts.
func infManySections() string {
	var text strings.Builder
	for i := range vmINFMaxSections {
		text.WriteString("[Extra" + strconv.Itoa(i) + "]\r\n")
	}

	return text.String()
}

func TestParseINFQuotesAndComments(t *testing.T) {
	inf, err := parseINF(infText("[Strings]", "A = \"x;y\" ; comment", "B = \"say \"\"hi\"\"\"", "C = one, \"two, three\""))
	require.NoError(t, err)
	require.Equal(t, []string{"x;y"}, inf.values("strings", "a"))
	require.Equal(t, []string{`say "hi"`}, inf.values("strings", "B"))
	require.Equal(t, []vmINFLine{{key: "C", value: `one, "two, three"`, fields: []string{"one", "two, three"}}}, inf.sections["strings"][2:])
}
