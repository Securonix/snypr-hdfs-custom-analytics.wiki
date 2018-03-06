## Branches in the `snypr-hdfs-custom-analytics` Repository

The following list is a description of the main types of branches we will have,
and what it means to those working with the snypr-hdfs-custom-analytics.

* 	`master`: this is the main branch of the repository, and is the one that
	vistors will see when they visit the repository page on GitHub by default.
	In general, it will __always__ reflect the most up to date release. Our
	goal is that cloning from master should always be possible and *stable*.

* 	`devel`: this is the branch where active work for the next release is.
	It should be generally stable, and if you're actively working on developing
	the Splunk SDK for Python or want the latest and greatest, this is where you want to
	be.

* 	`feature/*`: these are "topic" branches, where larger features or 
	experimental ones might be staged. There is no guarantee on when they will
	be merged back into `develop` (if ever)

* 	`release/*`: this is the release staging branch. Once the work in `develop`
	is done for a certain release, we will move it to a release staging branch
	for more testing and polishing. These are nearly stable branches.
