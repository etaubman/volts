declare module "virtual:volts-starters" {
  const archives: Record<"typescript" | "python", {
    files: string[];
    bytes: number;
    sha256: string;
    base64: string;
  }>;
  export default archives;
}
