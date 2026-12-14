/*
The directive inside this comment must not suppress a diagnostic in another
file. handler.go reports on line 17, the context parameter of IgnoresContext.
This block ends on that same line and carries the marker, so a match that
compares only line numbers would silence the report; analysistest would then
fail because the want comment found no diagnostic.

The padding below only moves the closing delimiter onto that line. It is
deliberately part of this comment: a // group would end on the marker line,
but the block is what makes the end position easy to control. Keep the closing
delimiter on line 17 whenever this file is edited.

The two lines below are padding as well, and they exist only so the comment
reaches the line the other file reports on.

connectnats:allow
*/
package handler
