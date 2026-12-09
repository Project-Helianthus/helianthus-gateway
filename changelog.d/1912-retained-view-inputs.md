## Retained GraphQL view arguments

Fields in driver-declared views can expose optional signed 32-bit GraphQL `Int` arguments. The Gateway passes each field selection's arguments to SemReg against the selected instance's cut. Omitted and null arguments use the driver default, and zero reaches the driver as a supplied value. Fields without declared inputs keep their existing resolution.
