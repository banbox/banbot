/** Folder ids of the strategy tree end with '/'. */

/** The folder named `name`, or undefined: "Trend" must not pick "MyTrend/". */
export function findFolder(keys: string[], name: string): string | undefined {
	return keys.find((key) => key === `${name}/`) ?? keys.find((key) => key.endsWith(`/${name}/`));
}
